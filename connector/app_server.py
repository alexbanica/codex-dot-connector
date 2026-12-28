"""Small client for the pinned Codex app-server stdio protocol."""

from __future__ import annotations

import json
import os
import subprocess
import threading
from pathlib import Path
from typing import Any

from .protocol import PROBE_MARKER, valid_execution_id


PROBE_PROMPT = f"Reply with exactly this marker and no other text: {PROBE_MARKER}"
MAX_LINE_BYTES = 1024 * 1024
ALLOWED_ITEM_TYPES = {"userMessage", "agentMessage", "reasoning"}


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
        self._active_threads: set[str] = set()

    def _ensure_started(self, timeout: float) -> None:
        if self.process is not None and self.process.poll() is None and self._initialized and not self._fatal:
            return
        self.shutdown()
        environment = os.environ.copy()
        codex_home = Path(environment.get("CODEX_HOME") or Path.home() / ".codex")
        config_file = codex_home / "config.toml"
        if config_file.exists() or config_file.is_symlink():
            raise AppServerError("connector requires an unconfigured Codex home")
        self.workspace.mkdir(parents=True, exist_ok=True)
        self.process = subprocess.Popen(
            [
                self.executable,
                "app-server",
                "--listen",
                "stdio://",
                "--strict-config",
                "--forced-login-method",
                "chatgpt",
                "--disable",
                "browser_use",
                "--disable",
                "computer_use",
                "--disable",
                "goals",
                "--disable",
                "unified_exec",
                "--enable",
                "skip_host_skill_discovery",
                "--config",
                "mcp_servers={}",
                "--config",
                "web_search=disabled",
                "--disable",
                "shell_tool",
                "--disable",
                "apps",
                "--disable",
                "plugins",
                "--disable",
                "remote_plugin",
                "--disable",
                "multi_agent",
                "--disable",
                "multi_agent_v2",
                "--disable",
                "skill_mcp_dependency_install",
            ],
            cwd=self.workspace,
            env=environment,
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            bufsize=0,
        )
        self._fatal = False
        self._pending.clear()
        threading.Thread(target=self._read_stdout, args=(self.process,), daemon=True).start()
        try:
            self.request("initialize", {
                "clientInfo": {"name": "codex-dot-connector", "title": "Codex Dot Connector",
                               "version": "1.0.0"}
            }, timeout)
            self.notify("initialized", {})
            effective = self.request("config/read", {
                "cwd": str(self.workspace), "excludeOrigins": True, "includeLayers": False,
            }, timeout).get("config")
            if not isinstance(effective, dict) or effective.get("mcp_servers"):
                raise AppServerError("app-server integrations are not disabled")
            self._initialized = True
        except AppServerError:
            self.shutdown()
            raise

    def ready(self, timeout: float) -> bool:
        self._ensure_started(timeout)
        with self._state_lock:
            if self._active_threads:
                return False
        account = self.request("account/read", {"refreshToken": False}, timeout).get("account")
        return isinstance(account, dict) and account.get("type") == "chatgpt"

    def _read_stdout(self, process: subprocess.Popen) -> None:
        try:
            while self.process is process:
                line = process.stdout.readline(MAX_LINE_BYTES + 1)
                if not line or len(line) > MAX_LINE_BYTES or not line.endswith(b"\n"):
                    return
                message = json.loads(line.decode("utf-8"))
                if not isinstance(message, dict):
                    return
                request_id = message.get("id")
                method = message.get("method")
                if isinstance(method, str):
                    if type(request_id) in (str, int):
                        self._record_tool_attempt()
                        self._deny_server_request(request_id)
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

    def _tool_attempt_path(self, thread_id: str) -> Path:
        if not valid_execution_id(thread_id):
            raise AppServerError("invalid execution identifier")
        return self.workspace / f".tool-attempt-{thread_id}"

    def _record_tool_attempt(self) -> None:
        with self._state_lock:
            threads = tuple(self._active_threads)
        if not threads:
            return
        for thread_id in threads:
            with self._tool_attempt_path(thread_id).open("wb") as marker:
                os.fsync(marker.fileno())
        directory = os.open(self.workspace, os.O_RDONLY | os.O_DIRECTORY)
        try:
            os.fsync(directory)
        finally:
            os.close(directory)

    def _deny_server_request(self, request_id: str | int) -> None:
        self._write({
            "id": request_id,
            "error": {"code": -32000, "message": "approval requests are disabled"},
        })

    def _track_notification(self, message: dict[str, Any]) -> None:
        params = message.get("params")
        if not isinstance(params, dict):
            return
        if message["method"] in {"item/started", "item/completed"}:
            item = params.get("item")
            if isinstance(item, dict) and item.get("type") not in ALLOWED_ITEM_TYPES:
                self._record_tool_attempt()
        elif message["method"] == "turn/completed":
            thread_id = params.get("threadId")
            if isinstance(thread_id, str):
                with self._state_lock:
                    self._active_threads.discard(thread_id)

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

    def create_thread(self, timeout: float) -> str:
        self._ensure_started(timeout)
        response = self.request(
            "thread/start",
            {
                "approvalPolicy": "never",
                "config": {"mcp_servers": {}},
                "cwd": str(self.workspace),
                "ephemeral": False,
                "sandbox": "read-only",
            },
            timeout,
        )
        self._require_read_only(response)
        thread = response.get("thread")
        thread_id = thread.get("id") if isinstance(thread, dict) else None
        if not isinstance(thread_id, str) or not valid_execution_id(thread_id):
            raise AppServerError("app-server returned an invalid thread")
        return thread_id

    def dispatch(self, thread_id: str, timeout: float) -> str:
        self._ensure_started(timeout)
        if not valid_execution_id(thread_id):
            raise AppServerError("invalid dispatch thread")
        with self._state_lock:
            if self._active_threads:
                raise AppServerError("previous dispatch may still be active")
            self._active_threads.add(thread_id)
        response = self.request(
            "turn/start",
            {
                "approvalPolicy": "never",
                "cwd": str(self.workspace),
                "input": [{"type": "text", "text": PROBE_PROMPT}],
                "sandboxPolicy": {"type": "readOnly", "networkAccess": False},
                "threadId": thread_id,
            },
            timeout,
        )
        turn = response.get("turn")
        turn_id = turn.get("id") if isinstance(turn, dict) else None
        if not isinstance(turn_id, str) or not valid_execution_id(turn_id):
            raise AppServerError("app-server returned an invalid turn")
        return turn_id

    def inspect(self, thread_id: str, turn_id: str | None, timeout: float) -> dict[str, Any]:
        self._ensure_started(timeout)
        try:
            resumed = self.request(
                "thread/resume",
                {
                    "approvalPolicy": "never",
                    "excludeTurns": True,
                    "sandbox": "read-only",
                    "threadId": thread_id,
                },
                timeout,
            )
            self._require_read_only(resumed)
        except AppServerError:
            return _inspection("ambiguous", turn_id, reason="thread_unavailable")

        page = self.request(
            "thread/turns/list",
            {"limit": 2, "sortDirection": "desc", "threadId": thread_id},
            timeout,
        )
        turns = page.get("data")
        if not isinstance(turns, list):
            return _inspection("ambiguous", turn_id, reason="turn_history_unavailable")
        if turn_id is None:
            if not turns:
                return _inspection("absent", None)
            if len(turns) != 1 or page.get("nextCursor") is not None:
                return _inspection("ambiguous", None, reason="multiple_candidate_turns")
            turn = turns[0]
        else:
            matches = [item for item in turns if isinstance(item, dict) and item.get("id") == turn_id]
            if not matches:
                return _inspection("absent", turn_id)
            turn = matches[0]
        if not isinstance(turn, dict) or not isinstance(turn.get("id"), str):
            return _inspection("ambiguous", turn_id, reason="invalid_turn_history")

        status = turn.get("status")
        resolved_id = turn["id"]
        if status == "inProgress":
            return _inspection("running", resolved_id)
        if status not in {"completed", "failed", "interrupted"}:
            return _inspection("ambiguous", resolved_id, reason="invalid_turn_history")
        with self._state_lock:
            self._active_threads.discard(thread_id)
        if self._tool_attempt_path(thread_id).is_file():
            return _inspection("failed", resolved_id, completed=status == "completed", reason="tool_attempt")
        if status != "completed":
            return _inspection("failed", resolved_id, reason="turn_failed")

        items_page = self.request(
            "thread/items/list",
            {"limit": 100, "sortDirection": "asc", "threadId": thread_id, "turnId": resolved_id},
            timeout,
        )
        entries = items_page.get("data")
        if not isinstance(entries, list):
            return _inspection("ambiguous", resolved_id, reason="turn_items_unavailable")
        if items_page.get("nextCursor") is not None:
            return _inspection("ambiguous", resolved_id, reason="turn_items_incomplete")
        if any(not isinstance(entry, dict) or entry.get("turnId") != resolved_id for entry in entries):
            return _inspection("ambiguous", resolved_id, reason="invalid_turn_items")
        items = [entry.get("item") for entry in entries]
        if any(not isinstance(item, dict) for item in items):
            return _inspection("ambiguous", resolved_id, reason="invalid_turn_items")
        if any(item.get("type") not in ALLOWED_ITEM_TYPES for item in items):
            return _inspection("failed", resolved_id, completed=True, reason="tool_attempt")
        messages = [item for item in items if item.get("type") == "agentMessage"]
        final_messages = [item for item in messages if item.get("phase") == "final_answer"]
        if final_messages:
            final_text = final_messages[-1].get("text")
        else:
            last = messages[-1] if messages else {}
            final_text = last.get("text") if last.get("phase") is None else None
        if final_text != PROBE_MARKER:
            return _inspection("failed", resolved_id, completed=True, reason="marker_mismatch")
        return _inspection("succeeded", resolved_id, completed=True, marker_verified=True)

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
        with self._state_lock:
            self._active_threads.clear()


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
