"""Bounded request/reply IPC for the local worker Unix socket."""

from __future__ import annotations

import json
import socket
import struct
from typing import Any


MAX_MESSAGE_BYTES = 64 * 1024
_HEADER = struct.Struct("!I")


class IPCError(RuntimeError):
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
