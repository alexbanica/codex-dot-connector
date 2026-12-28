from __future__ import annotations

import json
import socket
import struct
import unittest
from pathlib import Path
from unittest.mock import patch

from connector.adapters import ipc
from connector.adapters.app_server import AppServer
from connector.adapters.protocol import PROBE_MARKER
from connector.worker import Worker, _write_response


class IPCClientTests(unittest.TestCase):
    def test_call_round_trips_one_framed_object(self) -> None:
        class FakeConnection:
            def __init__(self) -> None:
                body = b'{"ok":true,"result":{"ready":true}}'
                self.response = struct.pack("!I", len(body)) + body
                self.sent = bytearray()

            def settimeout(self, value: float) -> None:
                self.timeout = value

            def connect(self, path: str) -> None:
                self.path = path

            def sendall(self, value: bytes) -> None:
                self.sent.extend(value)

            def recv(self, length: int) -> bytes:
                chunk, self.response = self.response[:length], self.response[length:]
                return chunk

            def close(self) -> None:
                pass

        connection = FakeConnection()
        with patch("connector.adapters.ipc.socket.socket", return_value=connection):
            result = ipc.call("/worker.sock", "ready", {}, timeout=1)
        self.assertEqual(result, {"ready": True})
        length = struct.unpack("!I", connection.sent[:4])[0]
        self.assertEqual(json.loads(connection.sent[4:4 + length]), {
            "operation": "ready", "payload": {}
        })

    def test_timeout_and_broken_connection_raise_ipc_error(self) -> None:
        class TimedOutConnection:
            def settimeout(self, value: float) -> None:
                pass

            def connect(self, path: str) -> None:
                pass

            def sendall(self, value: bytes) -> None:
                pass

            def recv(self, length: int) -> bytes:
                raise socket.timeout

            def close(self) -> None:
                pass

        class ClosedConnection(TimedOutConnection):
            def recv(self, length: int) -> bytes:
                return b""

        for connection in (TimedOutConnection(), ClosedConnection()):
            with patch("connector.adapters.ipc.socket.socket", return_value=connection):
                with self.assertRaises(ipc.IPCError):
                    ipc.call("/worker.sock", "ready", {}, timeout=0.02)

    def test_disconnected_client_does_not_raise_from_worker_response(self) -> None:
        class ClosedConnection:
            def sendall(self, value: bytes) -> None:
                raise BrokenPipeError

        _write_response(ClosedConnection(), {"ok": True, "result": {"turn_id": "turn_1"}})


class FakeAppServer(AppServer):
    def __init__(self) -> None:
        super().__init__(Path("/unused"), "codex")
        self.responses: dict[str, dict] = {}
        self.calls: list[tuple[str, dict]] = []

    def _ensure_started(self, timeout: float) -> None:
        return

    def request(self, method: str, params: dict, timeout: float) -> dict:
        self.calls.append((method, params))
        return self.responses[method]


READ_ONLY_RESPONSE = {"approvalPolicy": "never", "sandbox": {"type": "readOnly"}}


class WorkerContractTests(unittest.TestCase):
    def test_create_thread_and_dispatch_use_fixed_read_only_probe(self) -> None:
        app_server = FakeAppServer()
        app_server.responses["thread/start"] = {"thread": {"id": "thread_1"}, **READ_ONLY_RESPONSE}
        app_server.responses["turn/start"] = {"turn": {"id": "turn_1"}}
        worker = Worker(app_server)

        thread_result = worker.handle({"operation": "create_thread", "payload": {}})
        turn_result = worker.handle({
            "operation": "dispatch", "payload": {"thread_id": "thread_1"}
        })

        self.assertEqual(thread_result, {"ok": True, "result": {"thread_id": "thread_1"}})
        self.assertEqual(turn_result, {"ok": True, "result": {"turn_id": "turn_1"}})
        thread_params = app_server.calls[0][1]
        self.assertEqual(thread_params["sandbox"], "read-only")
        self.assertEqual(thread_params["config"], {"mcp_servers": {}})
        turn_params = app_server.calls[1][1]
        self.assertEqual(turn_params["input"][0]["text"], f"Reply with exactly this marker and no other text: {PROBE_MARKER}")
        self.assertEqual(turn_params["sandboxPolicy"], {"type": "readOnly", "networkAccess": False})

    def test_inspection_requires_completed_marker_and_rejects_tools(self) -> None:
        app_server = FakeAppServer()
        app_server.responses["thread/resume"] = READ_ONLY_RESPONSE
        app_server.responses["thread/turns/list"] = {
            "data": [{"id": "turn_1", "status": "completed"}]
        }
        app_server.responses["thread/items/list"] = {
            "data": [{"turnId": "turn_1", "item": {"type": "agentMessage", "phase": "final_answer", "text": PROBE_MARKER}}],
            "nextCursor": None,
        }
        result = app_server.inspect("thread_1", "turn_1", 1)
        self.assertEqual(result["state"], "succeeded")
        self.assertTrue(result["completed"])
        self.assertTrue(result["marker_verified"])

        app_server.responses["thread/items/list"] = {
            "data": [{"turnId": "turn_1", "item": {"type": "commandExecution"}}],
            "nextCursor": None,
        }
        result = app_server.inspect("thread_1", "turn_1", 1)
        self.assertEqual(result["state"], "failed")
        self.assertEqual(result["reason"], "tool_attempt")

    def test_commentary_marker_is_not_a_final_answer(self):
        app_server = FakeAppServer()
        app_server.responses["thread/resume"] = READ_ONLY_RESPONSE
        app_server.responses["thread/turns/list"] = {
            "data": [{"id": "turn_1", "status": "completed"}]
        }
        app_server.responses["thread/items/list"] = {
            "data": [{"turnId": "turn_1", "item": {
                "type": "agentMessage", "phase": "commentary", "text": PROBE_MARKER,
            }}],
        }
        result = app_server.inspect("thread_1", "turn_1", 1)
        self.assertEqual(result["state"], "failed")
        self.assertEqual(result["reason"], "marker_mismatch")
        self.assertTrue(result["completed"])

    def test_ambiguous_dispatch_with_multiple_candidate_turns_stays_ambiguous(self) -> None:
        app_server = FakeAppServer()
        app_server.responses["thread/resume"] = READ_ONLY_RESPONSE
        app_server.responses["thread/turns/list"] = {
            "data": [
                {"id": "turn_2", "status": "completed"},
                {"id": "turn_1", "status": "completed"},
            ]
        }
        result = app_server.inspect("thread_1", None, 1)
        self.assertEqual(result["state"], "ambiguous")
        self.assertEqual(result["reason"], "multiple_candidate_turns")


if __name__ == "__main__":
    unittest.main()
