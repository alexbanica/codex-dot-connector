import tempfile
import unittest
from hashlib import sha256
from pathlib import Path
from uuid import uuid4

from connector.adapters.repositories_v3 import RepositoryRegistration
from connector.adapters.store import Store
from connector.adapters.store_v3 import V3Store
from connector.application.orchestration_v3 import DecisionRejected, admit_assignment, execute_effect
from connector.config import AssignmentGrantV3, V3Config
from connector.domain.v3 import Candidate, Command


class EffectRecoveryTests(unittest.TestCase):
    def test_lost_create_ack_holds_intent_across_restart(self):
        starting_commit = "a" * 40
        assignment_id = str(uuid4())
        command = Command(
            "assign", assignment_id, role="explorer", repository_id="fixture",
            revision=starting_commit,
        )
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "connector.sqlite3"
            Store.initialize(path)
            store = Store(path)
            self.addCleanup(store.close)
            ledger = V3Store(store, 7)
            registration = RepositoryRegistration(
                "fixture", "https://github.com/example-org/example-repo", "123",
                frozenset({starting_commit}),
            )
            grant = AssignmentGrantV3(
                assignment_id, sha256(b"").hexdigest(), "fixture", starting_commit,
                frozenset({"explorer"}), frozenset({"read"}), 1, 4, 9,
            )
            config = V3Config(
                enabled=True, operator_user_ids=frozenset({4}), operator_app_ids=frozenset({9}),
                repositories=(registration,), grants=(grant,),
            )
            with self.assertRaises(DecisionRejected):
                admit_assignment(ledger, Candidate(5, command=command, author_id=4, app_id=10),
                                 config, queued_count=lambda: 0)
            self.assertFalse(ledger.seen(5))
            candidate = Candidate(5, command=command, author_id=4, app_id=9)
            with self.assertRaisesRegex(DecisionRejected, "assignment_queue_full"):
                admit_assignment(ledger, candidate, config, queued_count=lambda: config.max_queue_size)
            self.assertTrue(admit_assignment(ledger, candidate, config, queued_count=lambda: 0))

            intent = f"session_create:{assignment_id}"
            attempts = []

            def lost_ack():
                self.assertEqual(ledger.assignment_record(assignment_id)["effect_intent"], intent)
                attempts.append("called")
                raise TimeoutError

            self.assertEqual(
                execute_effect(ledger, assignment_id, intent, lost_ack,
                               authorize=lambda: True, observe=lambda _: None),
                "uncertain",
            )
            store.close()
            reopened = Store(path)
            self.addCleanup(reopened.close)
            ledger = V3Store(reopened, 7)
            self.assertEqual(ledger.assignment_record(assignment_id)["state"], "uncertain")
            with self.assertRaises(DecisionRejected):
                execute_effect(ledger, assignment_id, intent, lost_ack,
                               authorize=lambda: True, observe=lambda _: None)
            self.assertEqual(attempts, ["called"])


class LegacyStartupMigrationTests(unittest.TestCase):
    def test_v3_additive_migration_preserves_legacy_job_and_outbox_on_reopen(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "connector.sqlite3"
            Store.initialize(path)
            store = Store(path)
            job_id = "legacy-job"
            self.assertTrue(store.insert_job(job_id, 7, 40, "running"))
            store.enqueue("legacy-event", job_id, 40, '{"legacy":true}')
            store.close()

            normal_startup = Store(path)
            ledger = V3Store(normal_startup, 7)
            self.assertEqual(normal_startup.get_job(job_id).state, "running")
            self.assertEqual([event.event_id for event in normal_startup.pending_events()], ["legacy-event"])
            self.assertEqual(normal_startup.connection.execute("PRAGMA user_version").fetchone()[0], 1)
            normal_startup.close()

            reopened = Store(path)
            V3Store(reopened, 7)
            self.assertEqual(reopened.get_issue_job(7, 40).identity.job_id, job_id)
            self.assertEqual([event.body for event in reopened.pending_events()], ['{"legacy":true}'])
            reopened.close()
