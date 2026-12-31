"""Long-running isolated worker and framed Unix-socket server."""

from __future__ import annotations

from dataclasses import asdict
import json
import os
import signal
import socket
import stat
import struct
import threading
from pathlib import Path
from typing import Any

from .adapters.app_server import AppServer, AppServerError, StartRefused
from .adapters.protocol import valid_execution_id


MAX_MESSAGE_BYTES = 64 * 1024
_HEADER = struct.Struct("!I")
_SOCKET_PATH = Path(os.environ.get("CODEX_DOT_SOCKET", "/run/codex-dot/worker.sock"))
_WORKSPACE = Path(os.environ.get("CODEX_DOT_WORKSPACE", "/var/lib/probe"))
_APP_SERVER_TIMEOUT = float(os.environ.get("CODEX_DOT_APP_SERVER_TIMEOUT", "30"))
_SHUTDOWN = threading.Event()


class Worker:
    def __init__(self, app_server: AppServer) -> None:
        self.app_server = app_server

    def handle(self, request: Any) -> dict[str, Any]:
        if not isinstance(request, dict) or set(request) != {"operation", "payload"}:
            return {"ok": False, "error": "invalid_request"}
        operation = request.get("operation")
        payload = request.get("payload")
        if not isinstance(payload, dict):
            return {"ok": False, "error": "invalid_request"}
        try:
            result = self._dispatch(operation, payload)
        except StartRefused:
            return {"ok": False, "error": "start_refused"}
        except AppServerError:
            return {"ok": False, "error": "operation_failed"}
        except (OSError, ValueError, TypeError):
            return {"ok": False, "error": "operation_failed"}
        return {"ok": True, "result": result}

    def _dispatch(self, operation: Any, payload: dict[str, Any]) -> dict[str, Any]:
        if operation == "ready" and payload == {}:
            return {"ready": self.app_server.ready(_APP_SERVER_TIMEOUT)}
        if operation == "create_thread" and payload == {}:
            return {"thread_id": self.app_server.create_thread(_APP_SERVER_TIMEOUT)}
        if operation == "dispatch" and set(payload) == {"thread_id"}:
            thread_id = _identifier(payload["thread_id"])
            return {"turn_id": self.app_server.dispatch(thread_id, _APP_SERVER_TIMEOUT)}
        if operation == "inspect" and set(payload) == {"thread_id", "turn_id"}:
            thread_id = _identifier(payload["thread_id"])
            turn_id_value = payload["turn_id"]
            turn_id = None if turn_id_value is None else _identifier(turn_id_value)
            return self.app_server.inspect(thread_id, turn_id, _APP_SERVER_TIMEOUT)
        if operation == "v2_quiescent" and payload == {}:
            return {"quiescent": self.app_server.v2_quiescent(_APP_SERVER_TIMEOUT)}
        if operation == "v2_create" and payload == {}:
            return {"thread_id": self.app_server.v2_create(_APP_SERVER_TIMEOUT)}
        if isinstance(operation, str) and operation.startswith("v2_"):
            for name in ("thread_id", "turn_id", "boundary"):
                if name in payload and payload[name] is not None and not valid_execution_id(_identifier(payload[name])):
                    raise ValueError("invalid session identifier")
            thread = _identifier(payload.get("thread_id"))
            if operation == "v2_resume" and set(payload) == {"thread_id"}:
                return {"boundary": self.app_server.v2_resume(thread, _APP_SERVER_TIMEOUT)}
            if operation == "v2_start" and set(payload) == {"thread_id", "boundary", "instruction"}:
                return {"turn_id": self.app_server.v2_start(
                    thread, payload["boundary"], payload["instruction"], _APP_SERVER_TIMEOUT,
                )}
            if operation == "v2_inspect" and set(payload) == {"thread_id", "boundary", "turn_id"}:
                return asdict(self.app_server.v2_inspect(
                    thread, payload["boundary"], payload["turn_id"], _APP_SERVER_TIMEOUT,
                ))
            if operation == "v2_interrupt" and set(payload) == {"thread_id", "turn_id"}:
                self.app_server.v2_interrupt(thread, _identifier(payload["turn_id"]), _APP_SERVER_TIMEOUT)
                return {}
        raise ValueError("unsupported worker operation")


def _identifier(value: Any) -> str:
    if not isinstance(value, str) or not value or len(value) > 256 or "\x00" in value:
        raise ValueError("invalid identifier")
    return value


def _read_exact(connection: socket.socket, length: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < length:
        chunk = connection.recv(length - len(chunks))
        if not chunk:
            raise ConnectionError("connection closed")
        chunks.extend(chunk)
    return bytes(chunks)


def _read_request(connection: socket.socket) -> Any:
    length = _HEADER.unpack(_read_exact(connection, _HEADER.size))[0]
    if length == 0 or length > MAX_MESSAGE_BYTES:
        raise ValueError("invalid frame length")
    return json.loads(_read_exact(connection, length))


def _write_response(connection: socket.socket, response: dict[str, Any]) -> None:
    data = json.dumps(response, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    if not data or len(data) > MAX_MESSAGE_BYTES:
        data = b'{"ok":false,"error":"operation_failed"}'
    try:
        connection.sendall(_HEADER.pack(len(data)) + data)
    except OSError:
        # A caller can time out after an app-server dispatch is acknowledged.
        # Its disconnect must not stop the worker or trigger a redispatch.
        pass


def _serve_connection(connection: socket.socket, worker: Worker) -> None:
    with connection:
        connection.settimeout(35.0)
        try:
            request = _read_request(connection)
        except (OSError, UnicodeDecodeError, json.JSONDecodeError, ValueError):
            _write_response(connection, {"ok": False, "error": "invalid_request"})
            return
        _write_response(connection, worker.handle(request))


def _prepare_socket_path(path: Path) -> None:
    path.parent.mkdir(mode=0o2770, parents=True, exist_ok=True)
    try:
        info = path.lstat()
    except FileNotFoundError:
        return
    if not stat.S_ISSOCK(info.st_mode):
        raise RuntimeError("worker socket path is not a socket")
    probe = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    try:
        probe.settimeout(0.25)
        probe.connect(str(path))
    except OSError:
        path.unlink()
    else:
        raise RuntimeError("worker socket is already in use")
    finally:
        probe.close()


def _request_shutdown(signum: int, frame: Any) -> None:
    del signum, frame
    _SHUTDOWN.set()


def serve(socket_path: Path = _SOCKET_PATH, workspace: Path = _WORKSPACE) -> None:
    app_server = AppServer(workspace)
    worker = Worker(app_server)
    _prepare_socket_path(socket_path)
    listener = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    listener.bind(str(socket_path))
    os.chmod(socket_path, 0o660)
    listener.listen(8)
    listener.settimeout(0.5)
    signal.signal(signal.SIGTERM, _request_shutdown)
    signal.signal(signal.SIGINT, _request_shutdown)
    try:
        while not _SHUTDOWN.is_set():
            try:
                connection, _ = listener.accept()
            except TimeoutError:
                continue
            except OSError:
                if _SHUTDOWN.is_set():
                    break
                raise
            _serve_connection(connection, worker)
    finally:
        listener.close()
        app_server.shutdown()
        try:
            socket_path.unlink()
        except FileNotFoundError:
            pass


def main() -> None:
    serve()


if __name__ == "__main__":
    main()
