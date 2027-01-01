import tempfile
import unittest
import hashlib
import json
import sqlite3
from pathlib import Path
from uuid import uuid4

from connector.adapters.store import Store, StoreError
from connector.adapters.store_v3 import V3Store, WorkerOperationStore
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
        for name in ("v3_assignment_scopes", "v3_session_profiles", "v3_issue_origins", "v3_worker_operations", "v3_ownership", "v3_worker_bindings"):
            self.v3.db.execute(f"DROP TABLE {name}")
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
        self.assertEqual(migrated.db.execute("SELECT value FROM meta WHERE key='v3'").fetchone()[0], "6/7")
        self.assertEqual(migrated.db.execute("SELECT COUNT(*) FROM v3_questions").fetchone()[0], 0)

    def test_beta4_backup_migrates_without_mutating_the_original(self):
        command = Command("assignments", str(uuid4()))
        self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1")
        event = self.v3.emit_reply(5, command, "accepted", items=[])
        for name in ("v3_assignment_scopes", "v3_session_profiles", "v3_issue_origins", "v3_worker_operations", "v3_ownership", "v3_worker_bindings"):
            self.v3.db.execute(f"DROP TABLE {name}")
        self.v3.db.execute("UPDATE meta SET value='2/7' WHERE key='v3'")
        copy_path = self.path.with_name("copied.sqlite")
        backup = sqlite3.connect(copy_path)
        try:
            self.v3.db.backup(backup)
        finally:
            backup.close()

        copied_store = Store(copy_path)
        try:
            migrated = V3Store(copied_store, 7)
            self.assertEqual(migrated.pending_events()[0]["event_id"], event)
            self.assertEqual(migrated.db.execute("SELECT value FROM meta WHERE key='v3'").fetchone()[0], "6/7")
            self.assertEqual(migrated.db.execute("PRAGMA foreign_key_check").fetchall(), [])
        finally:
            copied_store.close()
        self.assertEqual(self.v3.db.execute("SELECT value FROM meta WHERE key='v3'").fetchone()[0], "2/7")

    def test_cutover_survives_reopen_and_never_reserves_historical_command_ids(self):
        command = Command("assignments", str(uuid4()))
        cutoff = "2027-01-01T10:00:00Z"
        self.v3.install_cutover(cutoff)
        historical = Candidate(5, command=command, issue_node_id="I_5", issue_created_at=cutoff)
        self.assertFalse(self.v3.claim(historical, grant_id="g", grant_revision="1"))
        self.assertIsNone(self.v3.command_issue(command.command_id))
        self.v3 = V3Store(self.store, 7)
        self.v3.install_cutover(cutoff)
        with self.assertRaises(StoreError):
            self.v3.install_cutover("2027-01-01T09:00:00Z")
        fresh = "2027-01-01T10:00:01Z"
        self.assertFalse(self.v3.claim(Candidate(6, command=command, issue_node_id="I_5",
                                                 issue_created_at=fresh), grant_id="g", grant_revision="1"))
        candidate = Candidate(7, command=command, issue_node_id="I_7", issue_created_at=fresh)
        self.assertTrue(self.v3.claim(candidate, grant_id="g", grant_revision="1"))
        self.assertEqual(self.v3.command_candidate(7), candidate)

    def test_other_worker_cannot_bind_during_ambiguous_dispatch(self):
        first, second = str(uuid4()), str(uuid4())
        for issue, assignment in enumerate((first, second), 5):
            command = Command("assignments", str(uuid4()))
            self.v3.claim(Candidate(issue, command=command), grant_id="g", grant_revision="1")
            self.v3.assignment(assignment_id=assignment, issue_number=issue, grant_id="g", grant_revision="1",
                               repository_id="fixture", starting_commit="a" * 40, role="explorer")
        self.v3.register_worker("worker-a", "volume-a", "first")
        self.v3.register_worker("worker-b", "volume-b", "first")
        self.assertEqual(self.v3.bind_worker(first, "worker-a", "first"), 1)
        self.assertTrue(self.v3.reserve_intent(first, "session_create"))
        self.v3.reconcile_intent(first, expected_intent="session_create", observed_state="uncertain")
        self.v3 = V3Store(self.store, 7)
        with self.assertRaises(StoreError):
            self.v3.bind_worker(second, "worker-b", "first")
        self.assertEqual(self.v3.bind_worker(first, "worker-a", "first"), 1)

    def test_controller_operations_are_separate_for_distinct_assignments(self):
        first, second, operation = str(uuid4()), str(uuid4()), str(uuid4())
        for issue, assignment in enumerate((first, second), 5):
            self.v3.claim(Candidate(issue, command=Command("assignments", str(uuid4()))),
                         grant_id="g", grant_revision="1")
            self.v3.assignment(assignment_id=assignment, issue_number=issue, grant_id="g", grant_revision="1",
                               repository_id="fixture", starting_commit="a" * 40, role="explorer")
        self.v3.register_worker("worker", "volume", "incarnation")
        self.assertEqual(self.v3.bind_worker(first, "worker", "incarnation"), 1)
        with self.assertRaises(StoreError):
            self.v3.reserve_worker_operation(
                first, "worker", "incarnation", 1, operation, "a" * 64,
                tool_turn=("snapshot", "thread", "terminal-turn"),
            )
        for assignment in (first, second):
            generation = self.v3.bind_worker(assignment, "worker", "incarnation")
            self.assertEqual(self.v3.reserve_worker_operation(
                assignment, "worker", "incarnation", generation, operation, "a" * 64), (True, None))
            self.v3.record_worker_response(
                assignment, "worker", "incarnation", generation, operation, assignment)
        for assignment in (first, second):
            self.assertEqual(self.v3.reserve_worker_operation(
                assignment, "worker", "incarnation", 1, operation, "a" * 64), (False, assignment))

    def test_worker_binding_fences_stale_incarnation_and_retains_operation(self):
        assignment_id, operation_id = str(uuid4()), str(uuid4())
        command = Command("assignments", str(uuid4()))
        self.v3.claim(Candidate(5, command=command), grant_id="g", grant_revision="r1")
        self.v3.assignment(assignment_id=assignment_id, issue_number=5, grant_id="g", grant_revision="r1",
                           repository_id="fixture", starting_commit="a" * 40, role="reviewer")
        self.v3.register_worker("worker-a", "volume-a", "first")
        self.v3.register_worker("worker-b", "volume-b", "first")
        generation = self.v3.bind_worker(assignment_id, "worker-a", "first")
        original = (assignment_id, "worker-a", "first", generation, operation_id)
        self.assertEqual(self.v3.reserve_worker_operation(*original, "a" * 64), (True, None))
        self.assertEqual(self.v3.reserve_worker_operation(*original, "a" * 64), (False, None))
        with self.assertRaises(StoreError):
            self.v3.bind_worker(assignment_id, "worker-b", "first")
        with self.assertRaises(StoreError):
            self.v3.register_worker("worker-a", "volume-b", "second")
        with self.assertRaises(StoreError):
            self.v3.register_worker("alias", "volume-a", "second")
        self.v3 = V3Store(self.store, 7)
        self.v3.register_worker("worker-a", "volume-a", "second")
        with self.assertRaises(StoreError):
            self.v3.record_worker_response(*original, '{}')
        recovered = (assignment_id, "worker-a", "second", generation, operation_id)
        self.assertEqual(self.v3.reserve_worker_operation(*recovered, "a" * 64), (False, None))
        stale_generation = (assignment_id, "worker-a", "second", generation + 1, operation_id)
        with self.assertRaises(StoreError):
            self.v3.record_worker_response(*stale_generation, '{}')
        self.v3.record_worker_response(*recovered, '{}')
        self.assertEqual(self.v3.reserve_worker_operation(*recovered, "a" * 64), (False, '{}'))
        with self.assertRaises(StoreError):
            self.v3.reserve_worker_operation(*recovered, "b" * 64)
        with self.assertRaises(StoreError):
            self.v3.record_worker_response(*recovered, '{"different":true}')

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


class WorkerOperationStoreTests(unittest.TestCase):
    def test_worker_replacement_retains_uncertain_and_completed_operations(self):
        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            operation = ("operation-1", "assignment-1", 1, "a" * 64)
            with WorkerOperationStore(state) as journal:
                store_id = journal.store_id
                self.assertEqual(journal.status(*operation), ("absent", None))
                self.assertEqual(journal.reserve(*operation), ("reserved", None))
                with self.assertRaises(StoreError), WorkerOperationStore(state):
                    self.fail("session store allowed concurrent owners")

            with WorkerOperationStore(state) as journal:
                self.assertEqual(journal.store_id, store_id)
                self.assertEqual(journal.reserve(*operation), ("uncertain", None))
                journal.finish(*operation, '{"turn_id":"turn-1"}')

            with WorkerOperationStore(state) as journal:
                self.assertEqual(journal.reserve(*operation), ("completed", '{"turn_id":"turn-1"}'))
                with self.assertRaises(StoreError):
                    journal.reserve("operation-1", "assignment-1", 2, "a" * 64)

    def test_draft_worker_journal_preserves_receipt_with_assignment_scoped_keys(self):
        from connector.adapters.store_v3 import _DRAFT_WORKER_OPERATIONS

        with tempfile.TemporaryDirectory() as directory:
            state = Path(directory)
            db = sqlite3.connect(state / "operations.sqlite3")
            try:
                db.execute(_DRAFT_WORKER_OPERATIONS)
                db.execute("INSERT INTO operations VALUES (?,?,?,?,?)", ("operation-1", "first", 1, "a" * 64, "{}"))
                db.commit()
            finally:
                db.close()
            with WorkerOperationStore(state) as journal:
                self.assertEqual(journal.reserve("operation-1", "first", 1, "a" * 64), ("completed", "{}"))
                self.assertEqual(journal.reserve("operation-1", "second", 1, "b" * 64), ("reserved", None))
