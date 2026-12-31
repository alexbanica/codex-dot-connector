"""V3 role and turn policy validation."""
from dataclasses import dataclass
import hashlib,tomllib
from pathlib import Path
from .app_server import AppServerError
@dataclass(frozen=True,slots=True)
class RolePolicy:
    role:str; model:str; reasoning_effort:str; developer_instructions:str; definition_digest:str; sandbox_ceiling:str="read-only"
def load_role_policy(path:Path,role:str)->RolePolicy:
    if path.is_symlink() or not path.is_file(): raise AppServerError('invalid role definition')
    raw=path.read_bytes()
    if len(raw)>65536: raise AppServerError('role definition limit')
    try: data=tomllib.loads(raw.decode())
    except (ValueError,UnicodeError): raise AppServerError('invalid role definition') from None
    if data.get('name')!=role or data.get('sandbox_mode','read-only') not in {'read-only','workspace-write'} or not isinstance(data.get('developer_instructions'),str): raise AppServerError('role policy mismatch')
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
        },
        "cwd": str(workspace), "developerInstructions": policy.developer_instructions,
        "dynamicTools": [], "ephemeral": False, "model": policy.model,
        "sandbox": "read-only",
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

    def create(self, timeout: float) -> str:
        if self.thread_id is not None:
            raise AppServerError("V3 thread already bound")
        self.thread_id = start_role_thread(
            self.server, self.workspace, self.policy, timeout, runner_isolation_verified=True,
        )
        return self.thread_id

    def start_turn(self, instruction: str, output_schema: dict, timeout: float) -> str:
        import json, re
        if self.thread_id is None or not isinstance(instruction, str) or not instruction.strip() or len(instruction.encode()) > 16384:
            raise AppServerError("invalid V3 turn request")
        if not isinstance(output_schema, dict) or len(json.dumps(output_schema).encode()) > 16384:
            raise AppServerError("invalid V3 output schema")
        _validate_schema_definition(output_schema)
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
            if any(not isinstance(item, dict) or item.get("type") not in {"userMessage", "reasoning", "agentMessage"} for item in items):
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
            else:
                raise V3IPCError("unsupported typed V3 operation")
            encoded = json.dumps(result, separators=(",", ":")).encode()
            if len(encoded) > 32768:
                raise V3IPCError("V3 result exceeds limit")
            return {"ok": True, "result": result}
        except (V3IPCError, AppServerError, OSError, ValueError, TypeError):
            return {"ok": False, "error": "operation_failed"}
