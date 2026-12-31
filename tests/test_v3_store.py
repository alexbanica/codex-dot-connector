import tempfile
import unittest
import hashlib
import json
from pathlib import Path
from uuid import uuid4

from connector.adapters.store import Store, StoreError
from connector.adapters.store_v3 import V3Store
from connector.domain.v3 import Candidate, Command


class StoreV3Tests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.path = Path(self.temp.name) / "ledger.sqlite"
        Store.initialize(self.path)
        self.store = Store(self.path)
        self.v3 = V3Store(self.store, 7)

    def tearDown(self):
        self.store.close()
        self.temp.cleanup()

    def test_additive_migration_and_provenance_claim(self):
        self.assertEqual(self.store.connection.execute("PRAGMA user_version").fetchone()[0], 1)
        command = Command("assignments", str(uuid4()))
        self.assertTrue(self.v3.claim(Candidate(5, command=command, author_id=4, app_id=9),
                                     grant_id="g", grant_revision="r1"))
        row = self.store.connection.execute("SELECT author_id,app_id FROM v3_commands").fetchone()
        self.assertEqual(tuple(row), (4, 9))
        self.assertFalse(self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1"))

    def test_intent_assignment_and_outbox(self):
        command = Command("assignments", str(uuid4()))
        self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1")
        assignment_id = str(uuid4())
        self.v3.assignment(assignment_id=assignment_id, issue_number=5, grant_id="g", grant_revision="r1",
                           repository_id="fixture", starting_commit="a" * 40, role="developer")
        self.assertTrue(self.v3.reserve_intent(assignment_id, "session_create"))
        self.assertFalse(self.v3.reserve_intent(assignment_id, "session_create"))
        self.v3.reconcile_intent(assignment_id, expected_intent="session_create", observed_state="uncertain")
        self.assertEqual(self.v3.assignment_record(assignment_id)["effect_intent"], "session_create")
        with self.assertRaises(StoreError):
            self.v3.reconcile_intent(assignment_id, expected_intent="stale", observed_state="running", clear_intent=True)
        self.v3.reconcile_intent(assignment_id, expected_intent="session_create", observed_state="running", clear_intent=True)
        self.v3.transition(assignment_id, "running")
        self.v3.transition(assignment_id, "completed", result="ok")
        with self.assertRaises(StoreError):
            self.v3.transition(assignment_id, "running")
        event_id = self.v3.emit(5, assignment_id=assignment_id, repository_id="fixture",
                                starting_commit="a" * 40, state="progress", summary="started")
        self.assertEqual(self.v3.pending_events()[0]["event_id"], event_id)
        from connector.adapters.protocol_v3 import parse_event
        self.assertEqual(parse_event(self.v3.pending_events()[0]["body"])["event_id"], event_id)
        self.v3.mark_delivered(event_id)
        self.assertEqual(self.v3.pending_events(), [])

    def test_pending_event_rejects_row_payload_identity_mismatch(self):
        command = Command("assignments", str(uuid4()))
        self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1")
        assignment_id = str(uuid4())
        self.v3.assignment(assignment_id=assignment_id, issue_number=5, grant_id="g", grant_revision="r1",
                           repository_id="fixture", starting_commit="a" * 40, role="developer")
        self.v3.emit(5, assignment_id=assignment_id, repository_id="fixture",
                     starting_commit="a" * 40, state="progress")
        self.v3.db.execute("UPDATE v3_outbox SET event_id=?", (str(uuid4()),))
        with self.assertRaises(StoreError):
            self.v3.pending_events()

    def test_incompatible_partial_schema_blocks_admission(self):
        self.v3.db.execute("DROP TABLE v3_outbox")
        self.v3.db.execute("CREATE TABLE v3_outbox (broken TEXT)")
        with self.assertRaises(StoreError):
            V3Store(self.store, 7)

    def test_beta1_migration_preserves_pending_events(self):
        command = Command("assignments", str(uuid4()))
        self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1")
        event = self.v3.emit_reply(5, command, "accepted", items=[])
        self.v3.db.execute("DROP TABLE v3_questions")
        self.v3.db.execute("DROP TABLE v3_turns")
        self.v3.db.execute("DROP TABLE v3_sessions")
        self.v3.db.execute(
            "CREATE TABLE v3_sessions (session_id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL "
            "REFERENCES v3_assignments(assignment_id), role TEXT NOT NULL, thread_id TEXT UNIQUE, "
            "turn_id TEXT, state TEXT NOT NULL, workflow_digest TEXT NOT NULL)"
        )
        self.v3.db.execute("UPDATE meta SET value='1/7' WHERE key='v3'")
        migrated = V3Store(self.store, 7)
        self.assertEqual(migrated.pending_events()[0]["event_id"], event)
        self.assertEqual(migrated.db.execute("SELECT value FROM meta WHERE key='v3'").fetchone()[0], "2/7")
        self.assertEqual(migrated.db.execute("SELECT COUNT(*) FROM v3_questions").fetchone()[0], 0)

    def test_command_candidate_and_operation_identity_survive_dispatch_ack(self):
        assignment_id, session_id = str(uuid4()), str(uuid4())
        assign = Command("assign", assignment_id, role="reviewer", repository_id="fixture",
                         revision="a" * 40, instruction="inspect")
        original = Candidate(5, command=assign, author_id=4, app_id=9)
        self.v3.claim(original, grant_id=assignment_id, grant_revision="1")
        self.v3.assignment(assignment_id=assignment_id, issue_number=5, grant_id=assignment_id,
                           grant_revision="1", repository_id="fixture", starting_commit="a" * 40,
                           role="reviewer")
        self.assertEqual(self.v3.command_candidate(5), original)
        self.assertEqual(self.v3.command_issue(assignment_id), 5)
        self.assertFalse(self.v3.global_busy())

        start = self.v3.reserve_operation(original, assignment_id, None, "thread_start")
        self.assertTrue(self.v3.global_busy())
        self.assertEqual(self.v3.pending_operation(assignment_id)["command_id"], assignment_id)
        self.v3.bind_session(assignment_id=assignment_id, session_id=session_id, role="reviewer",
                             thread_id="thread_1", workflow_digest="b" * 64, expected_intent=start)
        self.assertFalse(self.v3.global_busy())

        followup_id = str(uuid4())
        followup = Command("followup", followup_id, assignment_id=assignment_id,
                           session_id=session_id, instruction="inspect the next file")
        candidate = Candidate(6, command=followup, author_id=4, app_id=9)
        self.v3.claim(candidate, grant_id=assignment_id, grant_revision="1")
        provisional_id = str(uuid4())
        self.v3.reserve_turn_dispatch(
            candidate, assignment_id=assignment_id, session_id=session_id, dispatch_id=provisional_id,
            instruction_digest=hashlib.sha256(b"inspect").hexdigest(),
        )
        self.assertEqual(self.v3.pending_operation(assignment_id)["issue_number"], 6)
        self.v3.bind_turn(assignment_id=assignment_id, session_id=session_id,
                          dispatch_id=provisional_id, worker_turn_id="turn_1")
        self.assertIsNone(self.v3.pending_operation(assignment_id))
        self.assertEqual(self.v3.session_record(session_id)["turn_id"], "turn_1")
        self.assertTrue(self.v3.global_busy())

    def test_persists_session_turn_and_single_question_response(self):
        command = Command("assignments", str(uuid4()))
        self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1")
        assignment_id, session_id, turn_id = str(uuid4()), str(uuid4()), "turn_1"
        self.v3.assignment(assignment_id=assignment_id, issue_number=5, grant_id="g", grant_revision="r1",
                           repository_id="fixture", starting_commit="a" * 40, role="reviewer")
        self.v3.create_session(session_id=session_id, assignment_id=assignment_id, role="reviewer",
                               thread_id="thread_1", workflow_digest="b" * 64)
        self.v3.begin_turn(turn_id=turn_id, session_id=session_id, command_id=str(uuid4()), kind="assign",
                           instruction_digest=hashlib.sha256(b"inspect").hexdigest())
        self.assertEqual(self.v3.session_record(session_id)["state"], "running")
        correlation_id = self.v3.finish_assignment_turn(
            assignment_id=assignment_id, turn_id=turn_id, state="waiting",
            outcome='{"kind":"waiting","question":"Which file should I inspect?"}',
        )
        self.assertEqual(self.v3.assignment_record(assignment_id)["state"], "waiting")
        waiting_event = self.v3.pending_events()[0]
        self.assertEqual(waiting_event["issue_number"], 5)
        self.assertEqual(json.loads(waiting_event["body"])["correlation_id"], correlation_id)
        response_command = str(uuid4())
        self.assertTrue(self.v3.reserve_question_response(correlation_id=correlation_id,
                                                          session_id=session_id, command_id=response_command))
        self.assertFalse(self.v3.reserve_question_response(correlation_id=correlation_id,
                                                           session_id=session_id, command_id=str(uuid4())))
        question = self.v3.db.execute("SELECT state,response_command_id FROM v3_questions").fetchone()
        self.assertEqual(tuple(question), ("reserved", response_command))
        self.assertEqual(self.v3.session_record(session_id)["state"], "idle")
        self.v3.begin_turn(turn_id="turn_2", session_id=session_id, command_id=response_command,
                           kind="respond", correlation_id=correlation_id,
                           instruction_digest=hashlib.sha256(b"answer").hexdigest())
        with self.assertRaises(StoreError):
            self.v3.begin_turn(turn_id="turn_3", session_id=session_id, command_id=str(uuid4()),
                               kind="followup", instruction_digest=hashlib.sha256(b"skip question").hexdigest())


if __name__ == "__main__":
    unittest.main()
