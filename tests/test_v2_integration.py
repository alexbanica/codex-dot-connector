"""Restart windows through real SQLite state and the session coordinator."""

from dataclasses import replace
import json
from pathlib import Path
import sqlite3
import tempfile
import threading
import unittest
from unittest.mock import Mock

from connector.adapters.store import Store
from connector.application.ports import DispatchRefused, WorkerUnavailable
from connector.application.sessions import SessionLifecycle
from connector.config import ControllerConfig
from connector.domain.sessions import Candidate, Command, Output, Snapshot, TurnObservation

SID = "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa"
CID = "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"
RID = "cccccccc-cccc-4ccc-8ccc-cccccccccccc"


class RestartTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "connector.sqlite3"
        self.config = ControllerConfig("org", "repo", 7, 1, 10, frozenset({11}), frozenset({12}),
                                       state_dir=self.path.parent, v2_enabled=True, reconcile_seconds=1)
        with sqlite3.connect(self.path) as db:
            db.executescript((Path(__file__).parent / "fixtures/v1-ledger.sql").read_text())
        db.close()
        self.worker = Mock()
        self.worker.v2_quiescent.return_value = False
        self.worker.v2_create.return_value = "thread"
        self.worker.v2_resume.return_value = None
        self.worker.v2_start.return_value = "turn"
        self.worker.v2_inspect.return_value = TurnObservation("completed", "turn", Output("result", "done"))
        self.clock = 100.0
        self.queue = Mock()
        self.open()
        self.addCleanup(lambda: self.store.close())

    def open(self):
        self.store = Store(self.path)
        self.ledger = self.store.bind_configuration(self.config)
        self.service = SessionLifecycle(self.ledger, self.queue, self.worker, self.config,
                                        threading.Event(), clock=lambda: self.clock)

    def restart(self):
        self.store.close()
        self.open()
        self.service.recover()

    def test_create_intent_without_id_never_retried(self):
        with self.ledger.transaction():
            self.ledger.claim(Candidate(5, Command("create", CID, SID)))
            self.ledger.save(Snapshot(SID, "idle", command_id=CID))
            self.ledger.update(5, phase="creating")
        self.restart()
        self.assertEqual(self.ledger.snapshot(SID).state, "indeterminate")
        self.restart()
        self.worker.v2_create.assert_not_called()

    def test_lost_start_ack_reconciles_exactly_once_and_outbox_retries(self):
        self.worker.v2_start.side_effect = WorkerUnavailable()
        self.service.admit(Candidate(5, Command("create", CID, SID, "synthetic input")))
        self.restart()
        self.assertEqual(self.ledger.snapshot(SID).state, "completed")
        self.worker.v2_inspect.assert_called_with("thread", None, None)
        events = self.ledger.pending_events()
        self.queue.deliver.return_value = False
        self.service.deliver_outbox()
        self.restart()
        self.assertEqual(self.ledger.pending_events(), events)
        self.queue.deliver.return_value = True
        self.service.deliver_outbox()
        self.assertFalse(self.ledger.pending_events())
        self.worker.v2_start.assert_called_once()
        self.assertNotIn("synthetic input", repr(events))

    def test_reserved_response_recovery_and_definitive_refusal(self):
        snap = Snapshot(SID, "awaiting_input", "thread", "prior", CID, correlation_id=RID, question="Which?")
        with self.ledger.transaction():
            self.ledger.claim(Candidate(5, Command("respond", CID, SID, "blue", RID)))
            self.ledger.save(snap, (CID, RID))
        self.worker.v2_resume.return_value = "prior"
        self.worker.v2_start.side_effect = DispatchRefused()
        self.restart()
        self.assertEqual(self.ledger.snapshot(SID), snap)
        self.assertIsNone(self.ledger.reservation(SID))
        self.restart()
        self.worker.v2_start.assert_called_once()

    def test_acknowledged_response_does_not_reopen_request(self):
        self.worker.v2_inspect.return_value = TurnObservation("completed", "turn", Output("question", "Which?"))
        self.service.admit(Candidate(5, Command("create", CID, SID, "choose")))
        self.restart()
        request = self.ledger.snapshot(SID)
        self.worker.v2_resume.return_value = "turn"
        self.worker.v2_start.return_value = "next"
        self.service.admit(Candidate(6, Command("respond", RID, SID, "blue", request.correlation_id)))
        self.worker.v2_inspect.side_effect = WorkerUnavailable()
        self.clock += 2
        self.restart()
        self.assertTrue(self.service.busy())
        self.assertIsNone(self.ledger.snapshot(SID).correlation_id)
        self.assertEqual(self.ledger.snapshot(SID).state, "indeterminate")
        self.worker.v2_quiescent.return_value = True
        self.restart()
        self.assertFalse(self.service.busy())
        self.assertEqual(self.ledger.snapshot(SID).state, "indeterminate")
        self.assertEqual(self.worker.v2_start.call_count, 2)


    def test_lost_interrupt_restart_preserves_actual_result(self):
        self.service.admit(Candidate(5, Command("create", CID, SID, "synthetic")))
        self.worker.v2_interrupt.side_effect = WorkerUnavailable()
        self.service.admit(Candidate(6, Command("interrupt", RID, SID, turn_id="turn")))
        self.worker.v2_inspect.return_value = TurnObservation("running", "turn")
        self.restart()
        self.assertTrue(self.service.busy())
        self.worker.v2_inspect.return_value = TurnObservation("interrupted", "turn")
        self.restart()
        events = [json.loads(e.body) for e in self.ledger.pending_events()]
        self.assertEqual([e["state"] for e in events[-2:]], ["interrupted", "interrupted"])
        self.assertFalse(self.service.busy())
        self.restart()
        self.worker.v2_interrupt.assert_called_once_with("thread", "turn")
        self.assertEqual(self.ledger.snapshot(SID).state, "interrupted")

    def test_bound_but_unused_thread_is_resumed_once(self):
        with self.ledger.transaction():
            self.ledger.claim(Candidate(5, Command("create", CID, SID, "synthetic")))
            self.ledger.save(Snapshot(SID, "idle", "thread", command_id=CID))
            self.ledger.update(5, phase="bound")
        self.restart()
        self.restart()
        self.worker.v2_create.assert_not_called()
        self.worker.v2_start.assert_called_once_with("thread", None, "synthetic")
        self.assertEqual(self.ledger.snapshot(SID).state, "completed")

    def test_risk_after_uncertain_v1_is_not_a_new_dispatch(self):
        with self.store.transaction():
            self.store.insert_job(RID, 7, 3, "running")
            self.store.set_thread(RID, "legacy-thread")
            self.store.begin_dispatch(RID)
            self.store.set_state(RID, "indeterminate")
        from connector.domain.lifecycle import Inspection
        self.worker.inspect.return_value = Inspection("running", "prior")
        self.restart()
        self.assertTrue(self.service.busy())
        self.worker.inspect.return_value = Inspection("failed", "prior", reason="turn_failed")
        self.restart()
        self.assertFalse(self.service.busy())
        self.assertTrue(self.store.get_job(RID).dispatch_intent)
        self.assertEqual(self.store.get_job(RID).state, "indeterminate")
        self.worker.dispatch.assert_not_called()


class CoexistenceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / "connector.sqlite3"
        self.config = ControllerConfig("org", "repo", 7, 1, 10, frozenset({11}), frozenset({12}),
                                       state_dir=self.path.parent, v2_enabled=True, poll_seconds=0)
        db = sqlite3.connect(self.path)
        db.executescript((Path(__file__).parent / "fixtures/v1-ledger.sql").read_text())
        db.close()
        store = Store(self.path)
        store.bind_configuration(replace(self.config, v2_enabled=False))
        with store.transaction():
            store.insert_job(CID, 7, 2, "succeeded")
            store.enqueue("pending", CID, 2, '{"version":1,"state":"succeeded"}')
            store.insert_job(RID, 7, 3, "running")
            store.set_thread(RID, "legacy-thread")
            store.begin_dispatch(RID)
            store.set_turn(RID, "legacy-turn")
        store.close()
        self.comments = {}
        self.stopped = threading.Event()
        self.operations = []
        self.round = 0

    def issues(self):
        commands = {
            4: dict(command_id=CID, kind="create", session_id=SID, instruction="synthetic"),
            5: dict(command_id=RID, kind="list"),
        }
        if self.round >= 2:
            commands[6] = dict(command_id=SID, kind="create", session_id=SID, instruction="fresh task")
        return [{"number": n, "state": "open", "title": "codex-dot-session: test",
                 "node_id": f"I_{n}", "body": json.dumps({"version": 2, **cmd}),
                 "user": {"id": 11}, "performed_via_github_app": {"id": 12}}
                for n, cmd in commands.items()]

    def request(self, method, path, body=None):
        if path == "":
            return {"id": 7, "private": True, "visibility": "private"}
        if path.endswith("/user"):
            return {"id": 10}
        if path.endswith("/graphql"):
            number = body["variables"]["number"]
            issue = next(i for i in self.issues() if i["number"] == number)
            return {"data": {"repository": {"issue": dict(
                id=issue["node_id"], title=issue["title"], body=issue["body"],
                lastEditedAt=None, timelineItems={"totalCount": 0},
            )}}}
        if path.startswith("/issues?"):
            return self.issues()
        if path.startswith("/issues/comments/"):
            number = 1
        else:
            number = int(path.split("/")[2])
        comments = self.comments.setdefault(number, [])
        if method == "GET":
            return comments
        comment = {"id": number, "user": {"id": 10}, "body": body["body"]}
        if number == 1:
            self.round += 1
            if self.round > 5:
                self.fail("controller failed to reach terminal event")
            comments.clear()
        if number == 6 and json.loads(body["body"])["state"] == "completed":
            self.stopped.set()
        comments.append(comment)
        return comment

    def worker(self, socket, operation, payload, timeout):
        self.operations.append(operation)
        if operation == "inspect":
            self.assertEqual(payload, {"thread_id": "legacy-thread", "turn_id": "legacy-turn"})
            if self.round < 1:
                return dict(state="running", turn_id="legacy-turn")
            return dict(state="succeeded", turn_id="legacy-turn", completed=True, marker_verified=True)
        if operation == "ready":
            return {"ready": self.round > 0}
        if operation == "v2_create":
            return {"thread_id": "new-thread"}
        if operation == "v2_resume":
            return {"boundary": None}
        if operation == "v2_start":
            self.assertEqual(payload, dict(thread_id="new-thread", boundary=None, instruction="fresh task"))
            return {"turn_id": "new-turn"}
        if operation == "v2_inspect":
            self.assertEqual(payload["turn_id"], "new-turn")
            return dict(state="completed", turn_id="new-turn", output=dict(disposition="result", text="done"),
                        reason=None)
        self.fail(operation)

    def test_upgrade_v1_pending_and_uncertain_then_v2_no_replay(self):
        from unittest.mock import patch
        from connector import controller

        with patch("connector.adapters.github.GitHubClient._request", side_effect=self.request), \
                patch("connector.adapters.ipc.call", side_effect=self.worker):
            controller.run(self.config, "synthetic-token", self.stopped)
            self.stopped.clear()
            self.round = 3
            original = self.request

            def finish_poll(method, path, body=None):
                result = original(method, path, body)
                if path.startswith("/issues?"):
                    self.stopped.set()
                return result

            with patch("connector.adapters.github.GitHubClient._request", side_effect=finish_poll):
                controller.run(self.config, "synthetic-token", self.stopped)
        self.assertEqual(self.operations.count("v2_start"), 1)
        self.assertNotIn("dispatch", self.operations)
        self.assertEqual(json.loads(self.comments[2][0]["body"])["version"], 1)
        self.assertEqual(json.loads(self.comments[3][0]["body"])["state"], "succeeded")
        self.assertEqual(json.loads(self.comments[4][0]["body"])["reason_code"], "busy")
        self.assertEqual(json.loads(self.comments[5][-1]["body"])["sessions"], [])
        self.assertEqual(json.loads(self.comments[6][-1]["body"])["summary"], "done")
        self.assertNotIn("fresh task", repr(self.comments))
