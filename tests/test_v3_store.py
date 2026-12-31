import tempfile
import unittest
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


if __name__ == "__main__":
    unittest.main()
