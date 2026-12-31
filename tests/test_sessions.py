"""Deterministic lifecycle checks for persistent V2 sessions."""

import json
import tempfile
import threading
import unittest
from pathlib import Path

from connector.adapters.session_store import SessionStore
from connector.adapters.store import Store
from connector.application.sessions import SessionLifecycle
from connector.application.ports import WorkerUnavailable
from connector.config import ControllerConfig
from connector.domain.sessions import Candidate, Command, Output, TurnObservation


def uid(n):
    return f"00000000-0000-4000-8000-{n:012d}"


class FakeWorker:
    def __init__(self):
        self.created = 0
        self.started = []
        self.inspections = []
        self.interrupts = []
        self.resume_ids = []
        self.next_state = "completed"
        self.next_output = Output("result", "fixture result")
        self.next_turn = "turn-1"
        self.boundaries = {}
        self.unavailable = False
        self.quiescent = False

    def v2_create(self):
        self.created += 1
        return f"thread-{self.created}"

    def v2_resume(self, thread_id):
        self.resume_ids.append(thread_id)
        return self.boundaries.get(thread_id)

    def v2_start(self, thread_id, boundary, instruction):
        self.started.append((thread_id, boundary, instruction))
        self.boundaries[thread_id] = self.next_turn
        return self.next_turn

    def v2_inspect(self, thread_id, boundary, turn_id):
        self.inspections.append((thread_id, boundary, turn_id))
        if self.unavailable:
            raise WorkerUnavailable("synthetic lost observation")
        return TurnObservation(self.next_state, turn_id or self.next_turn, self.next_output)

    def v2_interrupt(self, thread_id, turn_id):
        self.interrupts.append((thread_id, turn_id))

    def v2_quiescent(self):
        return self.quiescent


class FakeQueue:
    def __init__(self):
        self.delivered = []

    def deliver(self, issue_number, body):
        self.delivered.append((issue_number, body))
        return True


class SessionLifecycleTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        path = Path(tmp.name) / "ledger.sqlite"
        Store.initialize(path)
        self.store = Store(path)
        self.addCleanup(self.store.close)
        self.ledger = SessionStore(self.store, 7)
        self.worker = FakeWorker()
        self.queue = FakeQueue()
        self.now = [100.0]
        self.config = ControllerConfig("owner", "repo", 7, 9, 10, frozenset({11}),
                                       allowed_app_ids=frozenset({12}), v2_enabled=True)
        self.service = SessionLifecycle(self.ledger, self.queue, self.worker, self.config,
                                        threading.Event(), clock=lambda: self.now[0])

    def admit(self, issue, kind, session=None, instruction=None, correlation=None, turn=None):
        command = Command(kind, uid(issue), session, instruction, correlation, turn)
        return self.service.admit(Candidate(issue, command=command))

    def events(self, issue):
        return [json.loads(e.body) for e in self.ledger.pending_events() if e.issue_number == issue]

    def test_create_send_inspect_and_list_use_persistent_thread(self):
        session = uid(101)
        self.admit(1, "create", session, "start synthetic task")
        snapshot = self.ledger.snapshot(session)
        self.assertEqual((snapshot.state, snapshot.thread_id, snapshot.turn_id),
                         ("running", "thread-1", "turn-1"))
        self.assertEqual(self.worker.started, [("thread-1", None, "start synthetic task")])
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(session).state, "completed")
        self.worker.next_turn = "turn-2"
        self.admit(2, "send", session, "continue synthetic task")
        self.assertEqual(self.worker.started[-1], ("thread-1", "turn-1", "continue synthetic task"))
        self.worker.next_state = "completed"
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(session).state, "completed")
        self.admit(3, "inspect", session)
        self.admit(4, "list")
        self.assertEqual(self.events(3)[-1]["snapshot"]["thread_id"], "thread-1")
        self.assertEqual(self.events(4)[-1]["sessions"][0]["session_id"], session)

    def test_create_without_instruction_and_resume_do_not_start_turn(self):
        session = uid(151)
        self.admit(5, "create", session)
        self.assertEqual(self.ledger.snapshot(session).state, "idle")
        self.admit(6, "resume", session)
        self.assertEqual(self.ledger.snapshot(session).state, "idle")
        self.assertEqual(self.worker.created, 1)
        self.assertEqual(self.worker.started, [])
        self.assertEqual(self.worker.resume_ids, ["thread-1", "thread-1"])

    def test_question_response_reservation_rejects_stale_and_cross_session(self):
        session = uid(201)
        self.worker.next_output = Output("question", "Which option should the task use?")
        self.admit(10, "create", session, "choose a path")
        self.service.recover()
        waiting = self.ledger.snapshot(session)
        self.assertEqual(waiting.state, "awaiting_input")
        self.assertTrue(waiting.correlation_id)
        starts = len(self.worker.started)
        self.admit(11, "respond", session, "Use the first option", uid(299))
        self.assertEqual(len(self.worker.started), starts)
        self.assertEqual(self.events(11)[-1]["reason_code"], "stale_correlation_id")
        self.admit(12, "respond", uid(202), "Use the first option", waiting.correlation_id)
        self.assertEqual(len(self.worker.started), starts)
        self.assertEqual(self.events(12)[-1]["reason_code"], "session_not_found")
        self.worker.next_output = Output("result", "safe response summary")
        self.worker.next_turn = "turn-2"
        self.admit(13, "respond", session, "Use the first option", waiting.correlation_id)
        self.assertEqual(self.worker.started[-1], ("thread-1", "turn-1", "Use the first option"))
        self.assertIsNone(self.ledger.snapshot(session).correlation_id)

    def test_running_slot_blocks_turns_but_reads_and_interrupt_target_exact_turn(self):
        session = uid(301)
        self.worker.next_state = "running"
        self.admit(20, "create", session, "long synthetic task")
        self.assertTrue(self.service.busy())
        started = len(self.worker.started)
        self.admit(21, "send", session, "must not queue")
        self.assertEqual(len(self.worker.started), started)
        self.assertEqual(self.events(21)[-1]["reason_code"], "busy")
        self.admit(22, "inspect", session)
        self.admit(23, "interrupt", session, turn="turn-1")
        self.assertEqual(self.worker.interrupts, [("thread-1", "turn-1")])
        self.assertTrue(self.service.busy(), "interrupt acknowledgment must not release the active slot")
        self.worker.next_state = "interrupted"
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(session).state, "interrupted")
        self.assertFalse(self.service.busy())

    def test_completion_wins_interrupt_race_and_lost_observation_holds_risk(self):
        session = uid(351)
        self.worker.next_state = "running"
        self.admit(24, "create", session, "long synthetic task")
        self.admit(25, "interrupt", session, turn="turn-1")
        self.worker.next_state = "completed"
        self.worker.next_output = Output("result", "finished before interrupt")
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(session).state, "completed")
        self.assertEqual(self.events(25)[-1]["reason_code"], "interrupt_too_late")

        other = uid(352)
        self.worker.next_state = "running"
        self.worker.unavailable = False
        self.admit(26, "create", other, "task with lost observation")
        self.worker.unavailable = True
        self.now[0] += self.config.reconcile_seconds
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(other).state, "indeterminate")
        self.assertTrue(self.service.busy())
        self.worker.quiescent = True
        self.service.recover()
        self.assertFalse(self.service.busy())
        self.assertEqual(self.ledger.snapshot(other).state, "indeterminate")

    def test_progress_cadence_and_terminal_work_immutability(self):
        session = uid(401)
        self.worker.next_state = "running"
        self.admit(30, "create", session, "long synthetic task")
        self.service.recover()
        self.now[0] += 14.9
        self.service.recover()
        self.assertEqual(sum(event["state"] == "progress" for event in self.events(30)), 0)
        self.now[0] += 0.1
        self.service.recover()
        self.assertEqual(sum(event["state"] == "progress" for event in self.events(30)), 1)
        self.worker.next_state = "completed"
        self.worker.next_output = Output("result", "done")
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(session).state, "completed")
        self.assertEqual(self.ledger.work(30).phase, "done")
        self.assertFalse(self.service.busy())

    def test_paginated_sessions_are_ordered_and_exclusive(self):
        for i in reversed(range(21)):
            self.admit(100+i, "create", uid(500+i))
        self.admit(121, "list")
        first = self.events(121)[-1]
        self.assertEqual([r["session_id"] for r in first["sessions"]], [uid(500+i) for i in range(20)])
        self.assertEqual(first["next_cursor"], uid(519))
        self.service.admit(Candidate(122, Command("list", uid(122), after_session_id=first["next_cursor"])))
        last = self.events(122)[-1]
        self.assertNotIn("next_cursor", last)
        self.assertEqual(last["sessions"][0]["session_id"], uid(520))

    def test_two_blockers_and_resume_preserve_exact_request(self):
        self.worker.next_output = Output("blocker", "Please provide one color.")
        for n in (41, 42):
            self.admit(n, "create", uid(n), "pick a palette")
            self.service.recover()
        first, second = self.ledger.snapshot(uid(41)), self.ledger.snapshot(uid(42))
        self.assertEqual(first.state, "blocked")
        self.assertNotEqual(first.correlation_id, second.correlation_id)
        self.admit(43, "resume", uid(41))
        self.assertEqual(self.ledger.snapshot(uid(41)), first)
        self.admit(44, "respond", uid(41), "blue", second.correlation_id)
        self.assertEqual(self.events(44)[-1]["reason_code"], "stale_correlation_id")
        self.admit(45, "send", uid(41), "green")
        self.assertEqual(self.events(45)[-1]["reason_code"], "outstanding_request")
        self.worker.next_turn = "turn-2"
        self.worker.next_output = Output("result", "Color selected.")
        self.admit(46, "respond", uid(41), "blue", first.correlation_id)
        self.service.recover()
        self.assertEqual(self.ledger.snapshot(uid(41)).summary, "Color selected.")
        self.admit(47, "respond", uid(41), "red", first.correlation_id)
        self.assertEqual(self.events(47)[-1]["reason_code"], "stale_correlation_id")
        self.assertEqual(len(self.worker.started), 3)

    def test_duplicate_and_edited_rejections_do_not_execute(self):
        cmd = Command("create", uid(50), uid(600), "synthetic input")
        self.service.admit(Candidate(50, reason="unauthorized_app"))
        self.service.admit(Candidate(50, cmd))
        self.assertFalse(self.worker.started)
        self.service.admit(Candidate(51, cmd))
        self.service.admit(Candidate(51, cmd))
        self.service.admit(Candidate(52, cmd))
        self.service.admit(Candidate(53, Command("send", uid(50), uid(600), "different")))
        for issue in (52, 53):
            self.assertEqual(self.events(issue)[0]["reason_code"], "duplicate_command_id")
        self.assertEqual(len(self.worker.started), 1)


    def test_raw_instruction_echoes_are_never_published(self):
        session = uid(600)
        self.admit(70, "create", session, "synthetic earlier prompt")
        self.service.recover()
        for i, text in enumerate(("Echo synthetic earlier prompt.", "Your reply was cyan."), 1):
            self.worker.next_turn = f"successor-{i}"
            self.worker.next_output = Output("question", text)
            self.admit(70+i, "send", session, "cyan")
            self.service.recover()
            self.assertEqual(self.events(70+i)[-1]["reason_code"], "disclosure_rejected")
            self.assertNotIn(text, repr(self.ledger.pending_events()))
            self.assertNotIn(text, repr(self.ledger.snapshot(session)))

    def test_rejected_interrupt_does_not_echo_requested_identifier(self):
        session = uid(700)
        self.admit(80, "create", session, "synthetic")
        self.admit(81, "interrupt", session, turn="ghp_private_canary")
        self.assertNotIn("turn_id", self.events(81)[-1])
        self.assertNotIn("canary", repr(self.ledger.pending_events()))
