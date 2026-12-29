"""Worker boundary checks for V2 session operations."""

import os
import shlex
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from connector.adapters.app_server import AppServer, AppServerError
from connector.domain.sessions import Output, TurnObservation
from connector.worker import Worker

FIXTURE = Path(__file__).parent / "fixtures" / "fake_app_server.py"


class RecordingAppServer:
    def __init__(self):
        self.calls = []

    def v2_create(self, timeout):
        self.calls.append(("create", timeout))
        return "thread-v2"

    def v2_resume(self, thread_id, timeout):
        self.calls.append(("resume", thread_id, timeout))
        return "turn-old"

    def v2_start(self, thread_id, boundary, instruction, timeout):
        self.calls.append(("start", thread_id, boundary, instruction, timeout))
        return "turn-new"

    def v2_inspect(self, thread_id, boundary, turn_id, timeout):
        self.calls.append(("inspect", thread_id, boundary, turn_id, timeout))
        return TurnObservation("completed", turn_id, Output("result", "fixture"))

    def v2_interrupt(self, thread_id, turn_id, timeout):
        self.calls.append(("interrupt", thread_id, turn_id, timeout))


class WorkerV2Tests(unittest.TestCase):
    def setUp(self):
        self.app_server = RecordingAppServer()
        self.worker = Worker(self.app_server)

    def request(self, operation, payload):
        return self.worker.handle({"operation": operation, "payload": payload})

    def test_create_resume_start_inspect_and_targeted_interrupt(self):
        self.assertEqual(self.request("v2_create", {}), {
            "ok": True, "result": {"thread_id": "thread-v2"},
        })
        self.assertEqual(self.request("v2_resume", {"thread_id": "thread-v2"}), {
            "ok": True, "result": {"boundary": "turn-old"},
        })
        self.assertEqual(self.request("v2_start", {
            "thread_id": "thread-v2", "boundary": "turn-old", "instruction": "synthetic",
        }), {"ok": True, "result": {"turn_id": "turn-new"}})
        self.assertEqual(self.request("v2_inspect", {
            "thread_id": "thread-v2", "boundary": "turn-old", "turn_id": "turn-new",
        }), {"ok": True, "result": {
            "state": "completed", "turn_id": "turn-new",
            "output": {"disposition": "result", "text": "fixture"}, "reason": None,
        }})
        self.assertEqual(self.request("v2_interrupt", {
            "thread_id": "thread-v2", "turn_id": "turn-new",
        }), {"ok": True, "result": {}})
        self.assertEqual(self.app_server.calls[-1][:3], ("interrupt", "thread-v2", "turn-new"))

    def test_rejects_extra_fields_and_bad_request_envelopes(self):
        self.assertEqual(self.request("v2_create", {"extra": 1}), {
            "ok": False, "error": "operation_failed",
        })
        self.assertEqual(self.worker.handle({"operation": "v2_create"}), {
            "ok": False, "error": "invalid_request",
        })
        self.assertEqual(self.request("v2_resume", {"thread_id": "", "extra": 1}), {
            "ok": False, "error": "operation_failed",
        })

    def test_v2_app_server_errors_are_fail_closed(self):
        class FailingServer(RecordingAppServer):
            def v2_inspect(self, thread_id, boundary, turn_id, timeout):
                raise ValueError("untrusted internal details")

        response = Worker(FailingServer()).handle({
            "operation": "v2_inspect",
            "payload": {"thread_id": "thread-v2", "boundary": None, "turn_id": None},
        })
        self.assertEqual(response, {"ok": False, "error": "operation_failed"})


class AppServerV2FixtureTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        home = root / "codex-home"
        home.mkdir()
        executable = root / "fake-codex"
        executable.write_text(
            "#!/bin/sh\nexec " + shlex.quote(sys.executable) + " "
            + shlex.quote(str(FIXTURE.resolve())) + ' "$@"\n'
        )
        executable.chmod(0o700)
        self.app = AppServer(root / "workspace", str(executable))
        self.addCleanup(self.app.shutdown)
        env_patch = patch.dict(os.environ, {
            "CODEX_HOME": str(home), "TEST_APPSERVER_APPROVAL": "0", "TEST_APPSERVER_MODE": "v2",
        })
        env_patch.start()
        self.addCleanup(env_patch.stop)

    def test_v2_thread_name_boundary_start_and_final_answer(self):
        thread_id = self.app.v2_create(2)
        self.assertEqual(thread_id, "thread-fixture")
        self.assertEqual(self.app.v2_resume(thread_id, 2), "turn-boundary")
        # A caller records the latest turn as its pre-send boundary. The fixture
        # presents one successor and inspection can recover it when its ID was lost.
        self.app.v2_start(thread_id, "turn-boundary", "synthetic instruction", 2)
        observation = self.app.v2_inspect(thread_id, "turn-boundary", None, 2)
        self.assertEqual(observation.state, "completed")
        self.assertEqual(observation.turn_id, "turn-fixture")
        self.assertEqual(observation.output, Output("result", "fixture answer"))

    def test_v2_start_and_interrupted_turn_are_targeted(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "v2_running"}):
            self.app.v2_create(2)
        turn_id = self.app.v2_start("thread-fixture", "turn-boundary", "synthetic instruction", 2)
        self.assertEqual(turn_id, "turn-fixture")
        self.app.v2_interrupt("thread-fixture", turn_id, 2)
        observed = self.app.v2_inspect("thread-fixture", "turn-boundary", turn_id, 2)
        self.assertEqual((observed.state, observed.turn_id), ("interrupted", turn_id))

    def test_untrusted_output_or_commentary_never_reaches_ipc(self):
        for mode, reason in (("v2_disclosure", "disclosure_rejected"), ("v2_commentary", "output_invalid")):
            with self.subTest(mode=mode), patch.dict(os.environ, {"TEST_APPSERVER_MODE": mode}):
                thread = self.app.v2_create(2)
                turn = self.app.v2_start(thread, "turn-boundary", "synthetic instruction", 2)
                result = self.app.v2_inspect(thread, "turn-boundary", turn, 2)
                self.assertEqual(result, TurnObservation("failed", turn, reason=reason))
                self.assertNotIn("canary", repr(result))
                self.app.shutdown()

    def test_v2_history_ambiguity_fails_closed(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "incomplete_history"}):
            with self.assertRaises(AppServerError):
                self.app.v2_resume("thread-fixture", 2)

    def test_v2_ambiguous_successor_fails_closed(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "ambiguous_successor"}):
            with self.assertRaises(AppServerError):
                self.app.v2_inspect("thread-fixture", "turn-boundary", None, 2)

    def test_v2_tool_attempt_fails_closed(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "tool_denial"}):
            self.app.v2_create(2)
            turn_id = self.app.v2_start("thread-fixture", "turn-boundary", "synthetic instruction", 2)
            observed = self.app.v2_inspect("thread-fixture", "turn-boundary", turn_id, 2)
            self.assertEqual((observed.state, observed.reason), ("failed", "tool_attempt"))

    def test_v2_exact_turn_id_returns_validated_final_answer(self):
        self.app.v2_create(2)
        turn_id = self.app.v2_start("thread-fixture", "turn-boundary", "synthetic instruction", 2)
        observed = self.app.v2_inspect("thread-fixture", "turn-boundary", turn_id, 2)
        self.assertEqual((observed.state, observed.turn_id), ("completed", turn_id))
        self.assertEqual(observed.output, Output("result", "fixture answer"))

    def test_verified_terminal_with_incomplete_items_releases_worker(self):
        thread = self.app.v2_create(2)
        turn = self.app.v2_start(thread, "turn-boundary", "synthetic instruction", 2)
        request = self.app.request

        def incomplete(method, params, timeout):
            if method == "thread/items/list":
                return {"nextCursor": "more", "data": []}
            return request(method, params, timeout)

        with patch.object(self.app, "request", side_effect=incomplete):
            observed = self.app.v2_inspect(thread, "turn-boundary", turn, 2)
        self.assertEqual(observed, TurnObservation("failed", turn, reason="output_invalid"))
        self.assertTrue(self.app.ready(2))

    def test_denial_marker_follows_dispatch_across_restart_but_not_next_turn(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "tool_denial"}):
            thread = self.app.v2_create(2)
            turn = self.app.v2_start(thread, "turn-boundary", "synthetic instruction", 2)
            self.assertEqual(self.app.v2_inspect(thread, "turn-boundary", turn, 2).reason, "tool_attempt")
        self.app.shutdown()
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "v2_successor"}):
            self.assertEqual(self.app.v2_inspect(thread, "turn-boundary", turn, 2).reason, "tool_attempt")
            successor = self.app.v2_start(thread, turn, "another synthetic task", 2)
            self.assertEqual(self.app.v2_inspect(thread, turn, successor, 2).state, "completed")

    def test_v2_thread_policy_mismatch_fails_closed(self):
        with patch.dict(os.environ, {"TEST_APPSERVER_MODE": "bad_policy"}):
            with self.assertRaises(AppServerError):
                self.app.v2_create(2)


if __name__ == "__main__":
    unittest.main()
