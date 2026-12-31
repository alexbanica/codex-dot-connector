"""V3 role and turn policy validation."""
from dataclasses import dataclass
import hashlib,tomllib
from pathlib import Path
from .app_server import AppServerError

V3_DYNAMIC_TOOLS = (
    {
        "type": "function", "name": "list_files",
        "description": "List one directory in the assigned immutable snapshot.",
        "inputSchema": {
            "type": "object", "properties": {
                "path": {"type": "string"}, "limit": {"type": "integer"},
                "cursor": {"type": "string"},
            }, "required": [], "additionalProperties": False,
        },
    },
    {
        "type": "function", "name": "read_file",
        "description": "Read a bounded UTF-8 text range from the assigned immutable snapshot.",
        "inputSchema": {
            "type": "object", "properties": {
                "path": {"type": "string"}, "offset": {"type": "integer"},
                "limit": {"type": "integer", "minimum": 1, "maximum": 4096},
            }, "required": ["path"], "additionalProperties": False,
        },
    },
    {
        "type": "function", "name": "search_text",
        "description": "Search bounded UTF-8 text in the assigned immutable snapshot.",
        "inputSchema": {
            "type": "object", "properties": {
                "query": {"type": "string"}, "path": {"type": "string"},
                "max_results": {"type": "integer"}, "max_bytes": {"type": "integer"},
            }, "required": ["query"], "additionalProperties": False,
        },
    },
)
@dataclass(frozen=True,slots=True)
class RolePolicy:
    role:str; model:str; reasoning_effort:str; developer_instructions:str; definition_digest:str; sandbox_ceiling:str="read-only"
def load_role_policy(path:Path,role:str)->RolePolicy:
    if path.is_symlink() or not path.is_file(): raise AppServerError('invalid role definition')
    raw=path.read_bytes()
    if len(raw)>65536: raise AppServerError('role definition limit')
    try: data=tomllib.loads(raw.decode())
    except (ValueError,UnicodeError): raise AppServerError('invalid role definition') from None
    if data.get('name')!=role or data.get('sandbox_mode','read-only') != 'read-only' or not isinstance(data.get('developer_instructions'),str): raise AppServerError('role policy mismatch')
    return RolePolicy(role,data.get('model',''),data.get('model_reasoning_effort','high'),data['developer_instructions'],hashlib.sha256(raw).hexdigest(),data.get('sandbox_mode','read-only'))

def start_role_thread(server, workspace: Path, policy: RolePolicy, timeout: float,
                      *, runner_isolation_verified: bool = False) -> str:
    """Start a role-bound thread only after outer isolation has been verified."""
    import re
    if not runner_isolation_verified:
        raise AppServerError("V3 runner isolation is not verified")
    workspace = workspace.resolve(strict=True)
    if workspace != server.workspace.resolve(strict=True) or not workspace.is_dir():
        raise AppServerError("app-server workspace does not match assignment")
    if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", policy.role):
        raise AppServerError("invalid role identity")
    server._ensure_started(timeout)
    result = server.request("thread/start", {
        "approvalPolicy": "never",
        "config": {
            "mcp_servers": {}, "plugins": {}, "web_search": "disabled",
            "model_reasoning_effort": policy.reasoning_effort,
            "tools": {"experimental_request_user_input": {"enabled": False}},
            "features": {
                "shell_tool": False, "unified_exec": False, "multi_agent": False,
                "multi_agent_v2": False, "apps": False, "plugins": False,
                "remote_plugin": False, "browser_use": False, "computer_use": False,
                "goals": False, "view_image": False, "image_generation": False,
                "skill_mcp_dependency_install": False,
                "defer_async_user_messaging": False, "send_message_to_user_async": False,
            },
        },
        "cwd": str(workspace), "developerInstructions": policy.developer_instructions,
        "dynamicTools": list(V3_DYNAMIC_TOOLS), "environments": [], "selectedCapabilityRoots": [],
        "ephemeral": False, "model": policy.model, "sandbox": "read-only",
    }, timeout)
    server._require_read_only(result)
    thread = result.get("thread")
    thread_id = thread.get("id") if isinstance(thread, dict) else None
    if not isinstance(thread_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", thread_id):
        raise AppServerError("invalid V3 thread identity")
    if result.get("model") != policy.model or result.get("reasoningEffort") != policy.reasoning_effort:
        raise AppServerError("app-server did not apply assigned model")
    return thread_id

class V3RoleSession:
    """Typed read-only role session returning only schema-checked JSON objects."""

    def __init__(self, server, workspace: Path, policy: RolePolicy, *, isolation_verified: bool):
        if not isolation_verified:
            raise AppServerError("V3 service isolation is not verified")
        self.server = server
        self.workspace = workspace.resolve(strict=True)
        if self.workspace != server.workspace.resolve(strict=True):
            raise AppServerError("workspace binding mismatch")
        self.policy = policy
        self.thread_id = None
        self.turn_id = None
        self.output_schema = None
        self._successful_tool_calls: set[tuple[str, str]] = set()

    def create(self, timeout: float) -> str:
        if self.thread_id is not None:
            raise AppServerError("V3 thread already bound")
        self.thread_id = start_role_thread(
            self.server, self.workspace, self.policy, timeout, runner_isolation_verified=True,
        )
        return self.thread_id

    def _verify_runtime_controls(self, timeout: float) -> None:
        """Check worker-reported service controls before every assigned turn."""
        response = self.server.request("config/read", {
            "cwd": str(self.workspace), "excludeOrigins": True, "includeLayers": False,
        }, timeout)
        effective = response.get("config") if isinstance(response, dict) else None
        features = effective.get("features") if isinstance(effective, dict) else None
        required_false = (
            "shell_tool", "unified_exec", "multi_agent", "multi_agent_v2", "apps",
            "plugins", "remote_plugin", "browser_use", "computer_use", "goals",
            "view_image", "image_generation", "skill_mcp_dependency_install",
            "defer_async_user_messaging", "send_message_to_user_async",
        )
        tools = effective.get("tools") if isinstance(effective, dict) else None
        user_input = tools.get("experimental_request_user_input") if isinstance(tools, dict) else None
        if (not isinstance(features, dict) or any(features.get(name) is not False for name in required_false)
                or effective.get("mcp_servers") != {} or effective.get("web_search") != "disabled"
                or effective.get("plugins") != {} or effective.get("apps") is not None
                or not isinstance(user_input, dict) or user_input.get("enabled") is not False):
            raise AppServerError("V3 runtime tool policy is not verified")

    def resume(self, thread_id: str, turn_id: str, role_digest: str, timeout: float,
               *, output_schema: dict | None = None) -> str:
        """Resume only the durable thread and role binding supplied by the ledger."""
        import re
        if (self.thread_id is not None or not isinstance(thread_id, str)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", thread_id)
                or not isinstance(turn_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", turn_id)
                or not isinstance(role_digest, str) or role_digest != self.policy.definition_digest):
            raise AppServerError("invalid V3 resume binding")
        if output_schema is not None:
            _validate_schema_definition(output_schema)
        response = self.server.request("thread/read", {
            "threadId": thread_id, "includeTurns": True,
        }, timeout)
        thread = response.get("thread") if isinstance(response, dict) else None
        turns = thread.get("turns") if isinstance(thread, dict) and thread.get("id") == thread_id else None
        if not isinstance(turns, list):
            raise AppServerError("durable V3 thread or turn binding is unavailable")
        durable_turn = next((turn for turn in turns if isinstance(turn, dict) and turn.get("id") == turn_id), None)
        if durable_turn is None:
            raise AppServerError("durable V3 thread or turn binding is unavailable")
        result = self.server.request("thread/resume", {
            "threadId": thread_id, "cwd": str(self.workspace), "model": self.policy.model,
            "environments": [],
            "selectedCapabilityRoots": [],
            "developerInstructions": self.policy.developer_instructions,
            "approvalPolicy": "never", "sandbox": "read-only",
            "runtimeWorkspaceRoots": [str(self.workspace)],
            "config": {
                "mcp_servers": {}, "plugins": {}, "web_search": "disabled",
                "model_reasoning_effort": self.policy.reasoning_effort,
                "tools": {"experimental_request_user_input": {"enabled": False}},
                "features": {name: False for name in (
                    "shell_tool", "unified_exec", "multi_agent", "multi_agent_v2", "apps",
                    "plugins", "remote_plugin", "browser_use", "computer_use", "goals",
                    "view_image", "image_generation", "skill_mcp_dependency_install",
                    "defer_async_user_messaging", "send_message_to_user_async",
                )},
            },
        }, timeout)
        resumed = result.get("thread") if isinstance(result, dict) else None
        resumed_id = resumed.get("id") if isinstance(resumed, dict) else None
        if resumed_id != thread_id:
            raise AppServerError("app-server resumed a different V3 thread")
        self.thread_id = thread_id
        self.turn_id = turn_id
        self.output_schema = output_schema
        return thread_id

    def start_turn(self, instruction: str, output_schema: dict, timeout: float) -> str:
        import json, re
        if self.thread_id is None or not isinstance(instruction, str) or not instruction.strip() or len(instruction.encode()) > 16384:
            raise AppServerError("invalid V3 turn request")
        if not isinstance(output_schema, dict) or len(json.dumps(output_schema).encode()) > 16384:
            raise AppServerError("invalid V3 output schema")
        _validate_schema_definition(output_schema)
        self._verify_runtime_controls(timeout)
        result = self.server.request("turn/start", {
            "approvalPolicy": "never", "cwd": str(self.workspace),
            "input": [{"type": "text", "text": instruction}],
            "outputSchema": output_schema,
            "sandboxPolicy": {"type": "readOnly", "networkAccess": False},
            "threadId": self.thread_id, "model": self.policy.model,
            "effort": self.policy.reasoning_effort,
        }, timeout)
        turn = result.get("turn")
        turn_id = turn.get("id") if isinstance(turn, dict) else None
        if not isinstance(turn_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", turn_id):
            raise AppServerError("invalid V3 turn identity")
        self.turn_id = turn_id
        self.output_schema = output_schema
        return turn_id

    def interrupt(self, turn_id: str, timeout: float) -> bool:
        import re
        if (self.thread_id is None or self.turn_id is None or turn_id != self.turn_id
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", turn_id)):
            raise AppServerError("V3 interrupt turn binding mismatch")
        result = self.server.request("turn/interrupt", {
            "threadId": self.thread_id, "turnId": turn_id,
        }, timeout)
        return result == {}

    def read_result(self, timeout: float) -> dict:
        import json
        if self.thread_id is None or self.turn_id is None:
            raise AppServerError("V3 turn is not bound")
        response = self.server.request("thread/read", {
            "threadId": self.thread_id, "includeTurns": True,
        }, timeout)
        thread = response.get("thread")
        turns = thread.get("turns") if isinstance(thread, dict) and thread.get("id") == self.thread_id else None
        if not isinstance(turns, list) or not turns:
            raise AppServerError("V3 result is not available")
        for turn in reversed(turns):
            if (not isinstance(turn, dict) or turn.get("id") != self.turn_id
                    or turn.get("status") != "completed"):
                continue
            items = turn.get("items")
            if not isinstance(items, list):
                raise AppServerError("V3 turn items are invalid")
            for item in items:
                if not isinstance(item, dict):
                    raise AppServerError("V3 turn item is invalid")
                if item.get("type") == "dynamicToolCall":
                    call_id = item.get("id")
                    if (item.get("tool") not in {"list_files", "read_file", "search_text"}
                            or item.get("status") != "completed" or item.get("success") is not True
                            or (call_id, item.get("tool")) not in self._successful_tool_calls):
                        raise AppServerError("V3 turn contains an unauthorized dynamic tool item")
                elif item.get("type") not in {"userMessage", "reasoning", "agentMessage"}:
                    raise AppServerError("V3 turn contains an unsupported tool item")
            messages = [item for item in items if item.get("type") == "agentMessage"]
            finals = [item for item in messages if item.get("phase") != "commentary"]
            if (len(finals) != 1 or finals[0].get("phase") not in (None, "final_answer")
                    or not isinstance(finals[0].get("text"), str)):
                raise AppServerError("V3 turn must contain exactly one final result")
            text = finals[0]["text"]
            if len(text.encode()) > 32768:
                raise AppServerError("V3 result exceeds limit")
            try: value = json.loads(text)
            except (ValueError, RecursionError): raise AppServerError("V3 result is not structured JSON") from None
            if not isinstance(value, dict): raise AppServerError("V3 result must be an object")
            if self.output_schema is None or not _matches_schema(value, self.output_schema):
                raise AppServerError("V3 result does not match the requested schema")
            return value
        raise AppServerError("V3 turn is not complete")



class V3DynamicToolDispatcher:
    """Run only the three static typed reader tools for the active turn."""

    def __init__(self, session: V3RoleSession, reader):
        self.session = session
        self.reader = reader

    def handle(self, params: dict) -> dict:
        import re
        import json
        if (not isinstance(params, dict)
                or set(params) - {"supportedResultFormat", "threadId", "turnId", "callId", "namespace", "tool", "arguments"}
                or not {"threadId", "turnId", "callId", "namespace", "tool", "arguments"} <= set(params)):
            raise AppServerError("invalid V3 dynamic tool request")
        if (self.session.thread_id is None or self.session.turn_id is None
                or params["threadId"] != self.session.thread_id
                or params["turnId"] != self.session.turn_id
                or not isinstance(params["callId"], str)
                or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", params["callId"])
                or params["namespace"] not in (None, "")
                or not isinstance(params["arguments"], dict)):
            raise AppServerError("V3 dynamic tool binding mismatch")
        tool = params["tool"]
        arguments = params["arguments"]
        if tool == "list_files" and set(arguments) <= {"path", "limit", "cursor"}:
            result = self.reader.list_files(**arguments)
        elif tool == "read_file" and set(arguments) <= {"path", "offset", "limit"} and "path" in arguments:
            result = self.reader.read_file(**arguments)
        elif tool == "search_text" and set(arguments) <= {"query", "path", "max_results", "max_bytes"} and "query" in arguments:
            result = self.reader.search_text(**arguments)
        else:
            raise AppServerError("unsupported V3 dynamic tool request")
        content = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
        if len(content.encode("utf-8")) > 32768:
            raise AppServerError("V3 dynamic tool result exceeds limit")
        self.session._successful_tool_calls.add((params["callId"], tool))
        return {"contentItems": [{"type": "inputText", "text": content}], "success": True}


def _validate_schema_definition(schema: dict) -> None:
    import json
    if len(json.dumps(schema).encode()) > 16384 or set(schema) - {"type", "properties", "required", "additionalProperties"} or schema.get("type") != "object":
        raise AppServerError("unsupported V3 output schema")
    properties = schema.get("properties")
    required = schema.get("required", [])
    if (not isinstance(properties, dict) or not isinstance(required, list)
            or not all(isinstance(k, str) and k in properties for k in required)
            or schema.get("additionalProperties") is not False):
        raise AppServerError("invalid V3 output schema")
    supported = {"string", "integer", "number", "boolean"}
    for rule in properties.values():
        if not isinstance(rule, dict) or set(rule) != {"type"} or rule.get("type") not in supported:
            raise AppServerError("unsupported V3 output schema")

def _matches_schema(value: dict, schema: dict) -> bool:
    properties = schema["properties"]
    if not all(name in value for name in schema.get("required", [])):
        return False
    if schema.get("additionalProperties") is False and not set(value) <= set(properties):
        return False
    expected = {"string": str, "integer": int, "number": (int, float), "boolean": bool}
    for name, item in value.items():
        if name not in properties: return False
        kind = properties[name]["type"]
        if kind == "integer" and type(item) is not int: return False
        if kind == "number" and type(item) not in (int, float): return False
        if kind == "boolean" and type(item) is not bool: return False
        if kind == "string" and not isinstance(item, str): return False
    return True

class V3Dispatcher:
    """Assignment-bound V3 message dispatcher, separate from the legacy worker."""

    def __init__(self, session: V3RoleSession, assignment_id: str, workspace_id: str):
        from .ipc_v3 import _ID
        if not _ID.fullmatch(assignment_id) or not _ID.fullmatch(workspace_id):
            raise AppServerError("invalid V3 dispatcher binding")
        self.session = session
        self.assignment_id = assignment_id
        self.workspace_id = workspace_id

    def handle(self, body: str | bytes, timeout: float) -> dict:
        from .ipc_v3 import parse_request, V3IPCError
        import json
        try:
            request = parse_request(body, self.assignment_id, self.workspace_id)
            operation, payload = request["operation"], request["payload"]
            if operation == "thread_start" and payload == {}:
                result = {"thread_id": self.session.create(timeout)}
            elif operation == "turn_start" and set(payload) == {"instruction", "output_schema"}:
                result = {"turn_id": self.session.start_turn(payload["instruction"], payload["output_schema"], timeout)}
            elif operation == "turn_inspect" and payload == {}:
                result = self.session.read_result(timeout)
            elif operation == "turn_interrupt" and set(payload) == {"turn_id"}:
                result = {"interrupted": self.session.interrupt(payload["turn_id"], timeout)}
            else:
                raise V3IPCError("unsupported typed V3 operation")
            encoded = json.dumps(result, separators=(",", ":")).encode()
            if len(encoded) > 32768:
                raise V3IPCError("V3 result exceeds limit")
            return {"ok": True, "result": result}
        except (V3IPCError, AppServerError, OSError, ValueError, TypeError):
            return {"ok": False, "error": "operation_failed"}
