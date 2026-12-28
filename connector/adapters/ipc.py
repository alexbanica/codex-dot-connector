"""Bounded request/reply IPC for the local worker Unix socket."""

from __future__ import annotations

import json
import socket
import struct
from typing import Any

from ..application.ports import WorkerUnavailable
from ..domain.lifecycle import Inspection
from .protocol import valid_execution_id


MAX_MESSAGE_BYTES = 64 * 1024
_HEADER = struct.Struct("!I")


class IPCError(WorkerUnavailable):
    """The worker did not return a valid response to an IPC request."""


def _read_exact(connection: socket.socket, length: int) -> bytes:
    chunks = bytearray()
    while len(chunks) < length:
        chunk = connection.recv(length - len(chunks))
        if not chunk:
            raise IPCError("worker closed the IPC connection")
        chunks.extend(chunk)
    return bytes(chunks)


def _encode_message(message: dict[str, Any]) -> bytes:
    try:
        body = json.dumps(message, separators=(",", ":"), ensure_ascii=True).encode("ascii")
    except (TypeError, ValueError) as exc:
        raise IPCError("IPC message is not JSON serializable") from exc
    if not body or len(body) > MAX_MESSAGE_BYTES:
        raise IPCError("IPC message exceeds the size limit")
    return _HEADER.pack(len(body)) + body


def _receive_message(connection: socket.socket) -> dict[str, Any]:
    length = _HEADER.unpack(_read_exact(connection, _HEADER.size))[0]
    if length == 0 or length > MAX_MESSAGE_BYTES:
        raise IPCError("worker response exceeds the size limit")
    try:
        result = json.loads(_read_exact(connection, length))
    except (UnicodeDecodeError, json.JSONDecodeError) as exc:
        raise IPCError("worker returned invalid JSON") from exc
    if not isinstance(result, dict):
        raise IPCError("worker response must be an object")
    return result


def call(
    socket_path: str,
    operation: str,
    payload: dict[str, Any],
    timeout: float = 30.0,
) -> dict[str, Any]:
    """Call one worker operation and return its object response."""
    request = {"operation": operation, "payload": payload}
    connection = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    connection.settimeout(timeout)
    try:
        connection.connect(socket_path)
        connection.sendall(_encode_message(request))
        response = _receive_message(connection)
    except (OSError, IPCError) as exc:
        if isinstance(exc, IPCError):
            raise
        raise IPCError("worker IPC request failed") from exc
    finally:
        connection.close()

    if response.get("ok") is True and isinstance(response.get("result"), dict):
        return response["result"]
    error = response.get("error")
    if isinstance(error, str) and error in {"invalid_request", "worker_unavailable", "operation_failed"}:
        raise IPCError(error)
    raise IPCError("worker returned an invalid response")


class SocketWorker:
    """Translate worker operations and inspection replies at the IPC boundary."""

    def __init__(self, socket_path: str, request_timeout: float) -> None:
        self.socket_path = socket_path
        self.request_timeout = request_timeout

    def ready(self) -> bool:
        try:
            return call(self.socket_path, "ready", {}, timeout=self.request_timeout).get("ready") is True
        except IPCError:
            return False

    def create_thread(self) -> str:
        response = call(self.socket_path, "create_thread", {}, timeout=self.request_timeout)
        return _required_id(response, "thread_id")

    def dispatch(self, thread_id: str) -> str:
        response = call(self.socket_path, "dispatch", {"thread_id": thread_id}, timeout=self.request_timeout)
        return _required_id(response, "turn_id")

    def inspect(self, thread_id: str, turn_id: str | None, timeout: float) -> Inspection:
        response = call(
            self.socket_path, "inspect", {"thread_id": thread_id, "turn_id": turn_id},
            timeout=min(self.request_timeout, timeout),
        )
        state = response.get("state")
        candidate = response.get("turn_id")
        if candidate is not None and (
            not isinstance(candidate, str) or not valid_execution_id(candidate)
            or (turn_id is not None and candidate != turn_id)
        ):
            return Inspection("ambiguous")
        reason = response.get("reason")
        return Inspection(
            state if isinstance(state, str) else "",
            candidate,
            response.get("completed") is True,
            response.get("marker_verified") is True,
            reason if isinstance(reason, str) else None,
        )


def _required_id(response: dict[str, Any], key: str) -> str:
    value = response.get(key)
    if not isinstance(value, str) or not valid_execution_id(value):
        raise ValueError(f"worker response omitted {key}")
    return value
