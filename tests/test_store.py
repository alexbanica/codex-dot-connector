import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace

from connector.store import ControllerLock, Store, StoreError


class StoreTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.path = Path(self.temporary.name) / "state" / "connector.sqlite3"

    def tearDown(self):
        self.temporary.cleanup()

    def test_initialization_is_explicit_and_refuses_overwrite(self):
        with self.assertRaises(StoreError):
            Store(self.path)
        Store.initialize(self.path)
        self.assertEqual(self.path.stat().st_mode & 0o777, 0o600)
        with self.assertRaises(StoreError):
            Store.initialize(self.path)

    def test_corrupt_initialized_state_is_refused(self):
        self.path.parent.mkdir(parents=True)
        self.path.write_bytes(b"not a sqlite database")
        with self.assertRaises(StoreError):
            Store(self.path)

    def test_claim_keys_and_terminal_state_are_durable(self):
        Store.initialize(self.path)
        store = Store(self.path)
        with store.transaction():
            self.assertTrue(store.insert_job("job-a", 7, 11, "accepted"))
            self.assertFalse(store.insert_job("job-a", 7, 12, "accepted"))
            self.assertFalse(store.insert_job("job-b", 7, 11, "accepted"))
            store.set_state("job-a", "succeeded", result_code="done")
        with store.transaction():
            store.set_state("job-a", "running")
        self.assertEqual(store.get_job("job-a")["state"], "succeeded")
        store.close()
        reopened = Store(self.path)
        self.assertEqual(reopened.get_issue_job(7, 11)["state"], "succeeded")
        reopened.close()

    def test_configuration_binding_rejects_identity_changes(self):
        Store.initialize(self.path)
        store = Store(self.path)
        config = SimpleNamespace(owner="owner", repository="repo", repository_id=7,
                                 reporter_user_id=99, heartbeat_issue=4,
                                 allowed_user_ids=frozenset({1}), allowed_app_ids=None)
        store.bind_configuration(config)
        with self.assertRaises(StoreError):
            store.bind_configuration(SimpleNamespace(**{**vars(config), "repository_id": 8}))
        store.close()

    def test_outbox_replay_has_stable_event_id(self):
        Store.initialize(self.path)
        store = Store(self.path)
        with store.transaction():
            store.insert_job("job-a", 7, 11, "accepted")
            store.enqueue("event-a", "job-a", 11, "status")
            store.enqueue("event-a", "job-a", 11, "different")
        events = store.pending_events()
        self.assertEqual(len(events), 1)
        self.assertEqual(events[0]["body"], "status")
        store.mark_delivered("event-a")
        self.assertEqual(store.pending_events(), [])
        store.close()

    def test_exclusive_controller_lock(self):
        lock_path = self.path.parent / "controller.lock"
        with ControllerLock(lock_path):
            with self.assertRaises(StoreError):
                with ControllerLock(lock_path):
                    pass


if __name__ == "__main__":
    unittest.main()
