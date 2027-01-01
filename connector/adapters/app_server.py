"""Small client for the pinned Codex app-server stdio protocol."""

from __future__ import annotations

import json
import subprocess
import threading
from pathlib import Path
from typing import Any

DISABLED_FEATURES = (
    "browser_use", "computer_use", "goals", "unified_exec", "shell_tool", "apps", "plugins", "remote_plugin",
    "multi_agent", "multi_agent_v2", "skill_mcp_dependency_install", "image_generation", "view_image",
    "sleep_tool", "tool_suggest", "hooks", "code_mode_host", "code_mode", "memories",
)
MAX_LINE_BYTES = 1024 * 1024
ALLOWED_ITEM_TYPES = {"userMessage", "agentMessage", "reasoning", "dynamicToolCall"}


class AppServerError(RuntimeError):
    """A bounded internal app-server failure."""




class AppServer:
    def __init__(self, workspace: Path, executable: str = "codex") -> None:
        self.workspace = workspace
        self.executable = executable
        self.process: subprocess.Popen[bytes] | None = None
        self._write_lock = threading.Lock()
        self._state_lock = threading.Lock()
        self._pending: dict[int, tuple[threading.Event, dict[str, Any]]] = {}
        self._next_id = 1
        self._fatal = False
        self._initialized = False


    def _check_controls(self, timeout: float) -> None:
        effective = self.request("config/read", {
            "cwd": str(self.workspace), "excludeOrigins": True, "includeLayers": False,
        }, timeout).get("config")
        features = effective.get("features") if isinstance(effective, dict) else None
        if (not isinstance(features, dict) or effective.get("mcp_servers") != {}
                or effective.get("web_search") != "disabled" or effective.get("plugins") != {}
                or effective.get("apps") is not None or features.get("skip_host_skill_discovery") is not True
                or any(features.get(key) is not False for key in DISABLED_FEATURES)):
            raise AppServerError("app-server integrations are not disabled")

    def ready(self, timeout: float) -> bool:
        self._ensure_started(timeout)
        account = self.request("account/read", {"refreshToken": False}, timeout).get("account")
        return isinstance(account, dict) and account.get("type") == "chatgpt"


    def _record_tool_attempt(self) -> None:
        self._fatal = True

    def _deny_server_request(self, request_id: str | int) -> None:
        self._write({
            "id": request_id,
            "error": {"code": -32000, "message": "approval requests are disabled"},
        })

    def _track_notification(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        method = message["method"]
        if method.endswith(("/requestApproval", "/requestUserInput", "/call")):
            self._record_tool_attempt()
            return
        if not isinstance(params, dict):
            return
        if method in {"item/started", "item/completed"}:
            item = params.get("item")
            if (not isinstance(item, dict) or not isinstance(item.get("type"), str)
                    or item["type"] not in ALLOWED_ITEM_TYPES):
                self._record_tool_attempt()

    def _fail_pending(self, process: subprocess.Popen) -> None:
        with self._state_lock:
            if self.process is not process:
                return
            self._fatal = True
            for event, result in self._pending.values():
                if not event.is_set():
                    result["message"] = None
                    event.set()

    def _write(self, message: dict[str, Any]) -> None:
        process = self.process
        if process is None or process.stdin is None or process.poll() is not None:
            raise AppServerError("app-server is unavailable")
        encoded = json.dumps(message, separators=(",", ":"), ensure_ascii=True).encode("ascii")
        if len(encoded) + 1 > MAX_LINE_BYTES:
            raise AppServerError("app-server message exceeds the size limit")
        with self._write_lock:
            try:
                process.stdin.write(encoded + b"\n")
                process.stdin.flush()
            except OSError as exc:
                raise AppServerError("app-server is unavailable") from exc

    def request(self, method: str, params: dict[str, Any], timeout: float) -> dict[str, Any]:
        with self._state_lock:
            if self._fatal:
                raise AppServerError("app-server is unavailable")
            request_id = self._next_id
            self._next_id += 1
            event = threading.Event()
            result: dict[str, Any] = {}
            self._pending[request_id] = (event, result)
        try:
            self._write({"id": request_id, "method": method, "params": params})
            if not event.wait(timeout):
                raise AppServerError("app-server request timed out")
            message = result.get("message")
            if not isinstance(message, dict):
                raise AppServerError("app-server is unavailable")
            if "error" in message:
                raise AppServerError("app-server rejected a request")
            response = message.get("result")
            if not isinstance(response, dict):
                raise AppServerError("app-server returned an invalid response")
            return response
        finally:
            with self._state_lock:
                self._pending.pop(request_id, None)

    def notify(self, method: str, params: dict[str, Any]) -> None:
        self._write({"method": method, "params": params})












    @staticmethod
    def _require_read_only(response: dict[str, Any]) -> None:
        sandbox = response.get("sandbox")
        if (response.get("approvalPolicy") != "never" or not isinstance(sandbox, dict)
                or sandbox.get("type") != "readOnly" or sandbox.get("networkAccess", False) is not False):
            raise AppServerError("app-server did not enforce read-only policy")

    def shutdown(self) -> None:
        process = self.process
        self._initialized = False
        self.process = None
        if process is None:
            return
        if process.stdin is not None:
            try:
                process.stdin.close()
            except OSError:
                pass
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            process.terminate()
            try:
                process.wait(timeout=2)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait()
        if process.stdout is not None:
            process.stdout.close()


def _inspection(
    state: str,
    turn_id: str | None,
    *,
    completed: bool = False,
    marker_verified: bool = False,
    reason: str | None = None,
) -> dict[str, Any]:
    return {
        "state": state,
        "turn_id": turn_id,
        "completed": completed,
        "marker_verified": marker_verified,
        "reason": reason,
    }
