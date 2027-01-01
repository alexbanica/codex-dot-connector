"""V3 role and turn policy validation."""
from dataclasses import dataclass, replace
import json
import hashlib,tomllib,os
from pathlib import Path
from .app_server import AppServer, AppServerError

V3_OUTCOME_SCHEMA = {
    "type": "object",
    "properties": {
        "kind": {"type": "string"},
        "status": {"type": "string"},
        "summary": {"type": "string"},
        "evidence": {
            "type": "array", "maxItems": 100,
            "items": {
                "type": "object",
                "properties": {
                    "path": {"type": "string"},
                    "start_line": {"type": "integer", "minimum": 1},
                    "end_line": {"type": "integer", "minimum": 1},
                },
                "required": ["path"], "additionalProperties": False,
            },
        },
        "question": {"type": "string"},
        "reason_code": {"type": "string"},
        "explanation": {"type": "string"},
    },
    "required": ["kind"], "additionalProperties": False,
}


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


class V3AppServer(AppServer):
    """App server transport that answers only registered V3 dynamic tool calls."""

    def __init__(self, workspace: Path, executable: str = "codex",
                 proxy_socket_path: Path | None = None) -> None:
        super().__init__(workspace, executable)
        self.proxy_socket_path = Path(proxy_socket_path) if proxy_socket_path else None
        self._v3_dispatchers = {}

    def _ensure_started(self, timeout: float) -> None:
        if self.proxy_socket_path is None:
            return super()._ensure_started(timeout)
        import sys
        import threading
        if self.process is not None and self.process.poll() is None and self._initialized and not self._fatal:
            return
        self.shutdown()
        import subprocess
        trusted_root = Path(__file__).resolve().parents[2]
        proxy_env = {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "HOME": os.environ.get("HOME", "/tmp"),
            "PYTHONPATH": str(trusted_root),
        }
        self.process = subprocess.Popen(
            [sys.executable, "-m", "connector.adapters.inference_v3", "proxy",
             str(self.proxy_socket_path)],
            cwd=trusted_root,
            env=proxy_env,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=0,
        )
        self._fatal = False
        self._pending.clear()
        self._sent_turn = False
        threading.Thread(target=self._read_stdout, args=(self.process,), daemon=True).start()
        try:
            self.request("initialize", {
                "clientInfo": {"name": "codex-dot-connector-v3", "title": "Project worker",
                               "version": "1.0.2"},
                "capabilities": {"experimentalApi": True},
            }, timeout)
            self.notify("initialized", {})
            self._check_controls(timeout)
            self._initialized = True
        except AppServerError:
            self.shutdown()
            raise

    def register_v3_dispatcher(self, thread_id: str, dispatcher) -> None:
        import re
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", thread_id):
            raise AppServerError("invalid V3 thread binding")
        self._v3_dispatchers[thread_id] = dispatcher

    def _read_stdout(self, process) -> None:
        import json
        try:
            while self.process is process:
                line = process.stdout.readline(1024 * 1024 + 1)
                if not line or len(line) > 1024 * 1024 or not line.endswith(b"\n"):
                    return
                message = json.loads(line.decode("utf-8"))
                if not isinstance(message, dict):
                    return
                request_id = message.get("id")
                method = message.get("method")
                if isinstance(method, str):
                    if type(request_id) in (str, int):
                        if method == "item/tool/call":
                            params = message.get("params")
                            thread_id = params.get("threadId") if isinstance(params, dict) else None
                            dispatcher = self._v3_dispatchers.get(thread_id)
                            try:
                                if dispatcher is None:
                                    raise AppServerError("unknown V3 dynamic tool binding")
                                result = dispatcher.handle(params)
                                self._write({"id": request_id, "result": result})
                            except (AppServerError, OSError, ValueError, TypeError):
                                self._write({"id": request_id, "error": {
                                    "code": -32000, "message": "V3 tool request rejected",
                                }})
                        else:
                            self._record_tool_attempt()
                            self._deny_server_request(request_id)
                    elif "id" in message:
                        self._record_tool_attempt()
                        return
                    else:
                        self._track_notification(message)
                elif type(request_id) is int:
                    with self._state_lock:
                        pending = self._pending.get(request_id)
                        if pending is not None:
                            event, result = pending
                            result["message"] = message
                            event.set()
        except (OSError, ValueError, RecursionError, AppServerError):
            return
        finally:
            self._fail_pending(process)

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


def load_beta5_explorer_policy(path: Path) -> RolePolicy:
    """Derive the connector outcome profile without changing the staged native role."""
    native = load_role_policy(path, "explorer")
    research, separator, _ = native.developer_instructions.partition(
        "\nSuppress routine child commentary."
    )
    if not separator or not research.strip() or not native.model:
        raise AppServerError("unrecognized native Explorer profile")
    instructions = research.rstrip() + """

Use the V3 turn outcome contract for the final reply. When more information is
needed, return a waiting outcome with one scoped question so the controller can
record its correlation. For a completed assignment return the requested concise
result and cite exact paths and line ranges from the assigned snapshot. Report
unavailable evidence with the applicable V3 outcome instead of inventing it.
"""
    definition = {
        "native_definition_sha256": native.definition_digest,
        "role": native.role,
        "model": native.model,
        "reasoning_effort": native.reasoning_effort,
        "sandbox": native.sandbox_ceiling,
        "developer_instructions": instructions,
        "outcome_schema": V3_OUTCOME_SCHEMA,
    }
    encoded = json.dumps(definition, sort_keys=True, ensure_ascii=True, separators=(",", ":")).encode("ascii")
    return replace(native, developer_instructions=instructions, definition_digest=hashlib.sha256(encoded).hexdigest())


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

    def __init__(self, server, workspace: Path, policy: RolePolicy, *, isolation_verified: bool,
                 tool_evidence=None, evidence_binding: tuple[str, str, str] | None = None):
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
        self.tool_evidence = tool_evidence
        self.evidence_binding = evidence_binding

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
        # The pinned app server omits this field from the typed Config response.
        # The authenticated bridge supplies the fixed override on its command line.
        bridge_enforced = (isinstance(self.server, V3AppServer)
                           and self.server.proxy_socket_path is not None
                           and user_input is None)
        if (not isinstance(features, dict) or any(features.get(name) is not False for name in required_false)
                or effective.get("mcp_servers") != {} or effective.get("web_search") != "disabled"
                or effective.get("plugins") != {} or effective.get("apps") is not None
                or not (bridge_enforced or isinstance(user_input, dict) and user_input.get("enabled") is False)):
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
        if output_schema is not None and output_schema != V3_OUTCOME_SCHEMA:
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
        self.server._require_read_only(result)
        resumed = result.get("thread") if isinstance(result, dict) else None
        resumed_id = resumed.get("id") if isinstance(resumed, dict) else None
        if resumed_id != thread_id:
            raise AppServerError("app-server resumed a different V3 thread")
        self.thread_id = thread_id
        self.turn_id = turn_id
        self.output_schema = output_schema
        return thread_id

    def start_turn(self, instruction: str, output_schema: dict, timeout: float,
                   *, dispatch_id: str | None = None) -> str:
        import json, re
        if self.thread_id is None or not isinstance(instruction, str) or not instruction.strip() or len(instruction.encode()) > 16384:
            raise AppServerError("invalid V3 turn request")
        if output_schema is not None and output_schema != V3_OUTCOME_SCHEMA:
            raise AppServerError("V3 output schema is controller-owned")
        output_schema = V3_OUTCOME_SCHEMA
        self._verify_runtime_controls(timeout)
        if dispatch_id is not None and not re.fullmatch(
                r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}",
                dispatch_id):
            raise AppServerError("invalid V3 dispatch identity")
        result = self.server.request("turn/start", {
            "approvalPolicy": "never", "cwd": str(self.workspace),
            **({"clientUserMessageId": dispatch_id} if dispatch_id is not None else {}),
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

    def inspect_turn(self, timeout: float) -> str:
        if self.thread_id is None or self.turn_id is None:
            raise AppServerError("V3 turn is not bound")
        response = self.server.request("thread/read", {
            "threadId": self.thread_id, "includeTurns": True,
        }, timeout)
        thread = response.get("thread")
        turns = thread.get("turns") if isinstance(thread, dict) and thread.get("id") == self.thread_id else None
        if not isinstance(turns, list):
            raise AppServerError("V3 turn evidence is unavailable")
        turn = next((entry for entry in turns
                     if isinstance(entry, dict) and entry.get("id") == self.turn_id), None)
        if turn is None:
            return "uncertain"
        state = turn.get("status")
        if state == "completed":
            return "completed"
        if state in {"inProgress", "running"}:
            return "running"
        if state in {"interrupted", "canceled", "cancelled"}:
            return "interrupted"
        if state in {"failed", "error"}:
            return "failed"
        return "uncertain"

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
                            or self.tool_evidence is None or self.evidence_binding is None
                            or not self.tool_evidence.contains(
                                *self.evidence_binding, self.thread_id, self.turn_id, call_id, item["tool"],
                            )):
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
            from .protocol_v3 import parse_turn_outcome
            try:
                return parse_turn_outcome(json.dumps(value))
            except ValueError as error:
                raise AppServerError("V3 result violates the fixed outcome contract") from error
        raise AppServerError("V3 turn is not complete")



class V3DynamicToolDispatcher:
    """Run only the three static typed reader tools for the active turn."""

    def __init__(self, session: V3RoleSession, reader, *, authorize=None):
        self.session = session
        self.reader = reader
        self.authorize = authorize

    def handle(self, params: dict) -> dict:
        import re
        import json
        if self.authorize is not None and not self.authorize():
            raise AppServerError("V3 tool authority is unavailable")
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
        valid = (
            tool == "list_files" and set(arguments) <= {"path", "limit", "cursor"}
            or tool == "read_file" and set(arguments) <= {"path", "offset", "limit"} and "path" in arguments
            or tool == "search_text" and set(arguments) <= {"query", "path", "max_results", "max_bytes"}
            and "query" in arguments
        )
        if not valid or self.session.tool_evidence is None or self.session.evidence_binding is None:
            raise AppServerError("unsupported tool or missing V3 tool evidence")
        result = self._dispatch_tool(params, tool, arguments)
        content = json.dumps(result, ensure_ascii=False, separators=(",", ":"))
        if len(content.encode("utf-8")) > 32768:
            raise AppServerError("V3 dynamic tool result exceeds limit")
        # Persist before returning success to app-server. A failed write means the
        # tool call is not acknowledged and cannot authorize a later result.
        self.session.tool_evidence.record(
            *self.session.evidence_binding, params["threadId"], params["turnId"],
            params["callId"], tool,
        )
        return {"contentItems": [{"type": "inputText", "text": content}], "success": True}


    def _dispatch_tool(self, params, tool, arguments):
        handlers = {
            "list_files": self.reader.list_files,
            "read_file": self.reader.read_file,
            "search_text": self.reader.search_text,
        }
        return handlers[tool](**arguments)


class V3WorkerToolDispatcher(V3DynamicToolDispatcher):
    """Controller gateway for dynamic tools with no local reader or executor."""

    def __init__(self, session, forward, *, authorize):
        if not callable(forward) or not callable(authorize):
            raise AppServerError("worker tool forwarding requires current authority")
        super().__init__(session, None, authorize=authorize)
        self.forward = forward

    def _dispatch_tool(self, params, tool, arguments):
        assignment_id, workspace_id, _profile_digest = self.session.evidence_binding
        binding = {
            "workspace_id": workspace_id,
            "thread_id": params["threadId"], "turn_id": params["turnId"], "call_id": params["callId"],
        }
        operation_id = hashlib.sha256(
            json.dumps([assignment_id, binding], sort_keys=True, separators=(",", ":")).encode(),
        ).hexdigest()
        receipt = self.forward(assignment_id, operation_id, {**binding, "tool": tool, "arguments": arguments})
        expected = {**binding, "assignment_id": assignment_id, "tool": tool}
        if (not isinstance(receipt, dict) or set(receipt) != expected.keys() | {"result"}
                or any(receipt[key] != value for key, value in expected.items())
                or not isinstance(receipt["result"], dict)
                or receipt["result"].get("snapshot_id") != workspace_id):
            raise AppServerError("worker tool receipt binding mismatch")
        if not self.authorize():
            raise AppServerError("V3 tool authority was lost before disclosure")
        return receipt["result"]


def _validate_schema_definition(schema: dict) -> None:
    import json
    if len(json.dumps(schema).encode()) > 16384:
        raise AppServerError("unsupported V3 output schema")

    def visit(value, depth=0):
        if depth > 12 or not isinstance(value, dict):
            return False
        allowed = {"type", "properties", "required", "additionalProperties", "items",
                   "enum", "minimum", "maximum", "minLength", "maxLength", "pattern"}
        if value.keys() - (allowed | {"maxItems"}):
            return False
        kind = value.get("type")
        if kind == "object":
            properties = value.get("properties")
            required = value.get("required", [])
            return (isinstance(properties, dict) and len(properties) <= 64
                    and isinstance(required, list) and all(key in properties for key in required)
                    and value.get("additionalProperties") is False
                    and all(isinstance(key, str) and visit(rule, depth + 1)
                            for key, rule in properties.items()))
        if kind == "array":
            return (isinstance(value.get("items"), dict) and visit(value["items"], depth + 1)
                    and type(value.get("maxItems", 128)) is int
                    and 0 <= value.get("maxItems", 128) <= 128)
        if kind in {"string", "integer", "number", "boolean"}:
            return True
        return False

    # maxItems is explicitly handled for arrays.
    if not visit(schema):
        raise AppServerError("unsupported V3 output schema")


def _matches_schema(value, schema: dict) -> bool:
    kind = schema.get("type")
    if kind == "object":
        properties = schema["properties"]
        if not isinstance(value, dict) or not all(name in value for name in schema.get("required", [])):
            return False
        if schema.get("additionalProperties") is False and not set(value) <= set(properties):
            return False
        return all(name in properties and _matches_schema(item, properties[name])
                   for name, item in value.items())
    if kind == "array":
        return isinstance(value, list) and len(value) <= schema.get("maxItems", 128) and all(
            _matches_schema(item, schema["items"]) for item in value
        )
    if kind == "string":
        if not isinstance(value, str):
            return False
        if len(value) < schema.get("minLength", 0) or len(value) > schema.get("maxLength", 65536):
            return False
        import re
        return "pattern" not in schema or re.fullmatch(schema["pattern"], value) is not None
    if kind == "integer":
        return type(value) is int and value >= schema.get("minimum", value) and value <= schema.get("maximum", value)
    if kind == "number":
        return type(value) in (int, float) and value >= schema.get("minimum", value) and value <= schema.get("maximum", value)
    if kind == "boolean":
        return type(value) is bool
    return False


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
