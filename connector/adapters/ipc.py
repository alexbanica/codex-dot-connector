"""Bounded request/reply IPC for the local worker Unix socket."""

from __future__ import annotations

import json
import socket
import struct
from typing import Any

from ..application.ports import DispatchRefused, WorkerUnavailable
from ..domain.lifecycle import Inspection
from ..domain.sessions import TurnObservation
from .protocol_v2 import parse_output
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
        try:
            connection.connect(socket_path)
        except OSError as exc:
            if operation == "v2_start":
                raise DispatchRefused("worker unavailable before start") from exc
            raise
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
    if operation == "v2_start" and response == {"ok": False, "error": "start_refused"}:
        raise DispatchRefused("worker refused start")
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

    def _v2(self, operation: str, keys: set[str], **payload) -> dict:
        for name in ("thread_id", "turn_id", "boundary"):
            if payload.get(name) is not None:
                _required_input_id(payload[name])
        response = call(self.socket_path, operation, payload, self.request_timeout)
        if response.keys() != keys:
            raise IPCError("invalid session reply")
        return response

    def v2_quiescent(self) -> bool:
        return self._v2("v2_quiescent", {"quiescent"})["quiescent"] is True

    def v2_create(self) -> str:
        return _required_input_id(self._v2("v2_create", {"thread_id"})["thread_id"])

    def v2_resume(self, thread_id: str) -> str | None:
        value = self._v2("v2_resume", {"boundary"}, thread_id=thread_id)["boundary"]
        return None if value is None else _required_input_id(value)

    def v2_start(self, thread_id: str, boundary: str | None, instruction: str) -> str:
        response = self._v2("v2_start", {"turn_id"}, thread_id=thread_id,
                            boundary=boundary, instruction=instruction)
        turn_id = _required_input_id(response["turn_id"])
        if turn_id == boundary:
            raise IPCError("repeated turn identifier")
        return turn_id

    def v2_inspect(self, thread_id: str, boundary: str | None, turn_id: str | None) -> TurnObservation:
        response = self._v2("v2_inspect", {"turn_id", "state", "output", "reason"},
                            thread_id=thread_id, boundary=boundary, turn_id=turn_id)
        state, reason = response["state"], response["reason"]
        observed = _required_input_id(response["turn_id"])
        if (state not in ("running", "completed", "failed", "interrupted")
                or observed == boundary or (turn_id is not None and observed != turn_id)
                or (reason is not None and (state != "failed" or reason not in
                    ("turn_failed", "tool_attempt", "output_invalid", "disclosure_rejected")))):
            raise IPCError("invalid session observation")
        if state == "completed":
            try:
                output = parse_output(json.dumps(response["output"], ensure_ascii=False))
            except ValueError as exc:
                raise IPCError("invalid session output") from exc
        elif response["output"] is not None:
            raise IPCError("unexpected session output")
        else:
            output = None
        return TurnObservation(state, observed, output, reason)

    def v2_interrupt(self, thread_id: str, turn_id: str) -> None:
        self._v2("v2_interrupt", set(), thread_id=thread_id, turn_id=turn_id)


def _required_id(response: dict[str, Any], key: str) -> str:
    value = response.get(key)
    if not isinstance(value, str) or not valid_execution_id(value):
        raise ValueError(f"worker response omitted {key}")
    return value


def _required_input_id(value: str) -> str:
    if not isinstance(value, str) or not valid_execution_id(value):
        raise IPCError("invalid identifier")
    return value
