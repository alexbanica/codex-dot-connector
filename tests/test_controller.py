import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

from connector import controller, ipc
from connector.github import GitHubError
from connector.store import Store


class ControllerTests(unittest.TestCase):
    def setUp(self):
        self.temporary = tempfile.TemporaryDirectory()
        self.path = Path(self.temporary.name) / "connector.sqlite3"
        Store.initialize(self.path)
        self.store = Store(self.path)
        self.config = SimpleNamespace(
            owner="owner", repository="repo", repository_id=7,
            allowed_user_ids=frozenset({21}), allowed_app_ids=None,
            socket_path=Path("/tmp/worker.sock"), request_timeout=1,
            reconcile_seconds=0, reporter_user_id=99, heartbeat_issue=3,
        )

    def tearDown(self):
        self.store.close()
        self.temporary.cleanup()

    def test_issue_claim_is_authorized_and_idempotent(self):
        issue = {"number": 5, "state": "open", "title": "codex-dot-probe: one",
                 "user": {"id": 21},
                 "body": '{"version":1,"job_id":"11111111-1111-4111-8111-111111111111","kind":"probe"}'}
        client = SimpleNamespace(repository_visibility=lambda: (7, True), open_issues=lambda prefix: [issue])
        with patch.object(controller, "_queue_event") as queue:
            controller._poll(client, self.store, self.config)
            controller._poll(client, self.store, self.config)
        self.assertEqual(self.store.get_job("11111111-1111-4111-8111-111111111111")["state"], "accepted")
        self.assertEqual(queue.call_count, 1)

    def test_rejected_issue_is_claimed_without_echoing_body(self):
        issue = {"number": 6, "state": "open", "title": "codex-dot-probe: one",
                 "user": {"id": 22}, "body": "private submitted text"}
        client = SimpleNamespace(repository_visibility=lambda: (7, True), open_issues=lambda prefix: [issue])
        with patch.object(controller, "_queue_event") as queue:
            controller._poll(client, self.store, self.config)
            controller._poll(client, self.store, self.config)
        rejected = self.store.get_issue_job(7, 6)
        self.assertEqual(rejected["state"], "rejected")
        self.assertEqual(rejected["reason"], "unauthorized_author")
        self.assertNotIn("private submitted text", repr(queue.call_args))
        self.assertEqual(queue.call_count, 1)

    def test_pull_request_candidate_is_rejected_and_never_accepted(self):
        issue = {"number": 7, "state": "open", "title": "codex-dot-probe: one",
                 "pull_request": {"url": "private"}, "user": {"id": 21},
                 "body": '{"version":1,"job_id":"11111111-1111-4111-8111-111111111111","kind":"probe"}'}
        client = SimpleNamespace(repository_visibility=lambda: (7, True), open_issues=lambda prefix: [issue])
        controller._poll(client, self.store, self.config)
        job = self.store.get_issue_job(7, 7)
        self.assertEqual(job["state"], "rejected")
        self.assertEqual(job["reason"], "pull_request")

    def test_only_one_valid_job_is_claimed_per_deployment(self):
        first = {"number": 8, "state": "open", "title": "codex-dot-probe: one", "user": {"id": 21},
                 "body": '{"version":1,"job_id":"11111111-1111-4111-8111-111111111111","kind":"probe"}'}
        second = {"number": 9, "state": "open", "title": "codex-dot-probe: two", "user": {"id": 21},
                  "body": '{"version":1,"job_id":"22222222-2222-4222-8222-222222222222","kind":"probe"}'}
        client = SimpleNamespace(repository_visibility=lambda: (7, True), open_issues=lambda prefix: [first, second])
        controller._poll(client, self.store, self.config)
        accepted = [job for job in self.store.jobs_needing_reconciliation() if job["state"] == "accepted"]
        self.assertEqual([job["job_id"] for job in accepted], ["11111111-1111-4111-8111-111111111111"])

    def test_dispatch_ack_loss_becomes_indeterminate_without_redispatch(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 8, "accepted")
        calls = []

        def fake_call(socket_path, operation, payload, timeout):
            calls.append(operation)
            if operation == "create_thread":
                return {"thread_id": "thread-1"}
            if operation == "dispatch":
                raise ipc.IPCError("acknowledgement lost")
            if operation == "inspect":
                return {"state": "absent", "turn_id": None, "completed": False,
                        "marker_verified": False, "reason": None}
            raise AssertionError(operation)

        with patch.object(controller.ipc, "call", side_effect=fake_call):
            controller._run_or_reconcile_job(None, self.store, self.config,
                                             self.store.get_job(job_id))
        job = self.store.get_job(job_id)
        self.assertEqual(job["state"], "indeterminate")
        self.assertEqual(calls.count("dispatch"), 1)

    def test_private_repository_mismatch_stops_before_poll(self):
        events = []
        with self.store.transaction():
            self.store.insert_job("job-a", 7, 8, "accepted")
        client = SimpleNamespace(repository_visibility=lambda: (9, False),
                                 open_issues=lambda prefix: events.append(prefix) or [])
        with self.assertRaises(Exception):
            controller._poll(client, self.store, self.config)
        self.assertEqual(events, [])

    def test_pre_dispatch_restart_can_resume_once(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 9, "accepted")
            self.store.set_thread(job_id, "thread-saved")
        operations = []

        def fake_call(socket_path, operation, payload, timeout):
            operations.append((operation, payload))
            if operation == "create_thread":
                return {"thread_id": "thread-new"}
            if operation == "dispatch":
                self.assertEqual(payload, {"thread_id": "thread-new"})
                return {"turn_id": "turn-new"}
            if operation == "inspect":
                return {"state": "succeeded", "turn_id": "turn-new", "completed": True,
                        "marker_verified": True, "reason": None}
            raise AssertionError(operation)

        with patch.object(controller.ipc, "call", side_effect=fake_call):
            controller._run_or_reconcile_job(None, self.store, self.config,
                                             self.store.get_job(job_id))
        self.assertEqual([item[0] for item in operations], ["create_thread", "dispatch", "inspect"])
        self.assertEqual(self.store.get_job(job_id)["state"], "succeeded")

    def test_restart_reconciles_recorded_turn_without_dispatch(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 10, "running")
            self.store.set_thread(job_id, "thread-saved")
            self.store.begin_dispatch(job_id)
            self.store.set_turn(job_id, "turn-recorded")
        calls = []

        def inspect(socket_path, operation, payload, timeout):
            calls.append((operation, payload))
            return {"state": "failed", "turn_id": "turn-recorded", "completed": False,
                    "marker_verified": False, "reason": "tool_attempt"}

        with patch.object(controller.ipc, "call", side_effect=inspect):
            controller._reconcile_jobs(None, self.store, self.config)
        self.assertEqual([operation for operation, _ in calls], ["inspect"])
        self.assertEqual(calls[0][1]["turn_id"], "turn-recorded")
        self.assertEqual(self.store.get_job(job_id)["state"], "failed")

    def test_in_flight_restart_waits_and_records_candidate_turn(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 11, "running")
            self.store.set_thread(job_id, "thread-saved")
            self.store.begin_dispatch(job_id)
        self.config.reconcile_seconds = 3
        calls = []

        def inspect(socket_path, operation, payload, timeout):
            calls.append(payload)
            if len(calls) == 1:
                return {"state": "running", "turn_id": "turn-candidate", "completed": False,
                        "marker_verified": False, "reason": None}
            return {"state": "succeeded", "turn_id": "turn-candidate", "completed": True,
                    "marker_verified": True, "reason": None}

        with patch.object(controller.ipc, "call", side_effect=inspect), patch.object(controller.time, "sleep"):
            controller._reconcile_jobs(None, self.store, self.config)
        job = self.store.get_job(job_id)
        self.assertEqual(job["state"], "succeeded")
        self.assertEqual(job["turn_id"], "turn-candidate")
        self.assertGreaterEqual(len(calls), 2)

    def test_lost_comment_ack_is_reconciled_without_duplicate_post(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 12, "accepted")
            self.store.enqueue("event-123", job_id, 12, '{"event_id":"event-123"}')
        class Client:
            created = 0
            visible = False

            def repository_visibility(self):
                return (7, True)

            def comments(self, issue_number):
                body = '{"event_id":"event-123"}' if self.visible else ""
                return [{"body": body, "user": {"id": 99}}]

            def create_comment(self, issue_number, body):
                self.created += 1
                self.visible = True
                raise GitHubError("write acknowledgement was lost")

        client = Client()
        with self.assertRaises(GitHubError):
            controller._deliver_outbox(client, self.store, self.config)
        controller._deliver_outbox(client, self.store, self.config)
        self.assertEqual(client.created, 1)
        self.assertEqual(self.store.pending_events(), [])

    def test_stop_during_poll_leaves_issue_unclaimed(self):
        stop = threading.Event()

        def issues(_prefix):
            stop.set()
            return [{"number": 27, "state": "open", "title": "codex-dot-probe: one",
                     "user": {"id": 21}, "body":
                     '{"version":1,"job_id":"11111111-1111-4111-8111-111111111111","kind":"probe"}'}]

        client = SimpleNamespace(repository_visibility=lambda: (7, True), open_issues=issues)
        controller._poll(client, self.store, self.config, stop)
        self.assertIsNone(self.store.get_issue_job(7, 27))

    def test_privacy_change_before_write_retains_outbox(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 28, "accepted")
            self.store.enqueue("event-123", job_id, 28, '{"event_id":"event-123"}')
        metadata = iter([(7, True), (7, False)])
        writes = []
        client = SimpleNamespace(repository_visibility=lambda: next(metadata),
                                 comments=lambda number: [],
                                 create_comment=lambda *args: writes.append(args))
        with self.assertRaisesRegex(Exception, "privacy"):
            controller._deliver_outbox(client, self.store, self.config)
        self.assertFalse(writes)
        self.assertEqual(len(self.store.pending_events()), 1)

    def test_rejection_keeps_valid_job_id_and_ignores_submitted_text(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        issue = {"number": 29, "state": "open", "title": "codex-dot-probe: one",
                 "user": {"id": 21},
                 "body": '{"version":1,"job_id":"' + job_id + '","kind":"hostile canary"}'}
        client = SimpleNamespace(repository_visibility=lambda: (7, True),
                                 open_issues=lambda prefix: [issue])
        with patch.object(controller.ipc, "call") as worker:
            controller._poll(client, self.store, self.config)
            controller._reconcile_jobs(client, self.store, self.config)
        worker.assert_not_called()
        payload = self.store.pending_events()[0]["body"]
        self.assertIn(job_id, payload)
        self.assertIn("unsupported_kind", payload)
        self.assertNotIn("hostile canary", payload)

    def test_duplicate_and_rejected_issue_edits_cannot_dispatch(self):
        accepted_id = "11111111-1111-4111-8111-111111111111"
        other_id = "22222222-2222-4222-8222-222222222222"
        with self.store.transaction():
            self.store.insert_job(accepted_id, 7, 30, "succeeded")

        def issue(number, job_id, author):
            return {"number": number, "state": "open", "title": "codex-dot-probe: one",
                    "user": {"id": author}, "body":
                    '{"version":1,"job_id":"' + job_id + '","kind":"probe"}'}

        issues = [issue(31, accepted_id, 21), issue(32, other_id, 22)]
        client = SimpleNamespace(repository_visibility=lambda: (7, True),
                                 open_issues=lambda prefix: issues)
        with patch.object(controller.ipc, "call") as worker:
            controller._poll(client, self.store, self.config)
            issues[1]["user"]["id"] = 21
            issues[0] = issue(31, other_id, 21)
            controller._poll(client, self.store, self.config)
            controller._reconcile_jobs(client, self.store, self.config)
        worker.assert_not_called()
        self.assertEqual(self.store.get_issue_job(7, 31)["reason"], "duplicate_job_id")
        self.assertEqual(self.store.get_issue_job(7, 32)["reason"], "unauthorized_author")
        self.assertIsNone(self.store.get_job(other_id))

    def test_shutdown_preserves_unfinished_dispatch_for_restart(self):
        job_id = "11111111-1111-4111-8111-111111111111"
        with self.store.transaction():
            self.store.insert_job(job_id, 7, 33, "running")
            self.store.set_thread(job_id, "thread-saved")
            self.store.begin_dispatch(job_id)
        stop = threading.Event()
        self.config.reconcile_seconds = 30
        self.config.shutdown_seconds = 0

        def inspect(socket_path, operation, payload, timeout):
            self.assertEqual(operation, "inspect")
            stop.set()
            return {"state": "running", "turn_id": "turn-saved", "completed": False}

        with patch.object(controller.ipc, "call", side_effect=inspect), patch.object(controller.time, "sleep"):
            controller._reconcile_jobs(None, self.store, self.config, stop)
        job = self.store.get_job(job_id)
        self.assertEqual(job["state"], "running")
        self.assertEqual(job["turn_id"], "turn-saved")
        self.assertTrue(job["dispatch_intent"])


if __name__ == "__main__":
    unittest.main()
