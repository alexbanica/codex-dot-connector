import json
import sqlite3
import tempfile
from dataclasses import replace
import unittest
from pathlib import Path

from connector.adapters.store import Store, StoreError
from connector.adapters.session_store import SessionStore
from connector.domain.sessions import Candidate, Command, Snapshot
from connector.config import ControllerConfig


class SessionStoreTests(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.TemporaryDirectory()
        path = Path(self.tmp.name) / "ledger.sqlite"
        Store.initialize(path)
        self.store = Store(path)
        self.sessions = SessionStore(self.store, 7)

    def tearDown(self):
        self.store.close()
        self.tmp.cleanup()

    def test_migration_claim_snapshot_reservation_events_and_work(self):
        command = Command("create", "11111111-1111-4111-8111-111111111111", "22222222-2222-4222-8222-222222222222")
        self.assertTrue(self.sessions.claim(Candidate(4, command=command)))
        self.assertFalse(self.sessions.claim(Candidate(4, command=command)))
        self.assertEqual(self.sessions.work(4).command, command)
        self.sessions.update(4, phase="running", progress_at=10.0)
        self.assertEqual(self.sessions.work(4).phase, "running")
        with self.assertRaises(ValueError):
            self.sessions.update(4, command=Command("list", command.command_id))
        snap = Snapshot(command.session_id, "awaiting_input", command_id=command.command_id,
                        correlation_id="33333333-3333-4333-8333-333333333333", question="Which?")
        self.sessions.save(snap, (command.command_id, "33333333-3333-4333-8333-333333333333"))
        self.assertEqual(self.sessions.snapshot(command.session_id), snap)
        self.assertEqual(self.sessions.reservation(command.session_id), (command.command_id, "33333333-3333-4333-8333-333333333333"))
        self.sessions.save(snap)
        self.assertIsNone(self.sessions.reservation(command.session_id))
        self.sessions.emit(4, "accepted")
        self.assertEqual(len(self.sessions.pending_events()), 1)
        self.sessions.mark_delivered(self.sessions.pending_events()[0].event_id)
        self.assertEqual(self.sessions.pending_events(), [])
        SessionStore(self.store, 7)

    def test_rejection_is_persisted_and_emitted(self):
        self.assertFalse(self.sessions.claim(Candidate(8, reason="invalid_body")))
        self.assertTrue(self.sessions.seen(8))
        self.assertEqual(len(self.sessions.pending_events()), 1)

    def test_duplicate_command_is_sticky_rejection(self):
        command = Command("list", "44444444-4444-4444-8444-444444444444")
        self.assertTrue(self.sessions.claim(Candidate(1, command=command)))
        self.assertFalse(self.sessions.claim(Candidate(2, command=command)))
        self.assertTrue(self.sessions.seen(2))
        self.assertEqual(len(self.sessions.pending_events()), 1)

    def test_old_v1_configuration_remains_identical(self):
        config = ControllerConfig("owner", "repo", 7, 9, 10, frozenset({11}), frozenset({12}))
        self.store.bind_configuration(config)
        raw = self.store.connection.execute("SELECT value FROM meta WHERE key='configuration'").fetchone()[0]
        self.assertNotIn("v2_enabled", raw)

    def test_incomplete_layout_fails_closed(self):
        self.store.connection.execute("DROP TABLE v2_sessions")
        with self.assertRaises(RuntimeError):
            SessionStore(self.store, 7)



    def test_event_and_command_rollback_together_and_delivery_is_stable(self):
        cmd = Command("list", "44444444-4444-4444-8444-444444444444")
        with self.assertRaises(ValueError), self.sessions.transaction():
            self.sessions.claim(Candidate(5, cmd))
            self.sessions.emit(5, "accepted")
            self.sessions.emit(5, "invalid")
        self.assertFalse(self.sessions.seen(5))
        self.assertFalse(self.sessions.pending_events())
        with self.sessions.transaction():
            self.sessions.claim(Candidate(5, cmd))
            self.sessions.emit(5, "accepted")
            self.sessions.emit(5, "completed", sessions=[])
            self.sessions.update(5, phase="done")
        events = self.sessions.pending_events()
        self.assertEqual([json.loads(e.body)["sequence"] for e in events], [1, 2])
        self.assertEqual(SessionStore(self.store, 7).pending_events(), events)
        with self.assertRaises(StoreError):
            self.sessions.update(5, phase="accepted")
        with self.assertRaises(StoreError):
            self.store.bind_configuration(ControllerConfig("org", "repo", 7, 9, 10, frozenset({11})))
