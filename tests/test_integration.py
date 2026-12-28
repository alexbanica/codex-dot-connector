"""Two fictional queues through the controller, GitHub client and durable ledger."""

import io
import json
import tempfile
import threading
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import Mock, patch
from urllib.parse import urlsplit

from connector import controller
from connector.adapters import protocol
from connector.adapters.queue import GitHubQueue, QueueError
from connector.config import ControllerConfig


class QueueFixture:
    def __init__(self, config, token, job_id, stop):
        self.config = config
        self.token = token
        self.job_id = job_id
        self.stop = stop
        self.comments = {config.heartbeat_issue: [], 10: []}
        self.heartbeats = []
        self.stop_on_poll = False
        self.request_count = 0

    def open(self, request, timeout):
        self.request_count += 1
        assert self.request_count <= 100, "fixture controller exceeded request budget"
        assert request.get_header("Authorization") == f"Bearer {self.token}"
        assert timeout > 0
        url = urlsplit(request.full_url)
        assert url.scheme == "https" and url.netloc == "api.github.com"
        path = url.path
        base = f"/repos/{self.config.owner}/{self.config.repository}"
        if path == "/user":
            return self.response({"id": self.config.reporter_user_id})
        if path == base:
            return self.response({"id": self.config.repository_id, "private": True, "visibility": "private"})
        if path == base + "/issues":
            if self.stop_on_poll:
                self.stop.set()
            return self.response([{
                "number": 10, "state": "open", "title": protocol.REQUEST_TITLE_PREFIX + " test",
                "user": {"id": next(iter(self.config.allowed_user_ids))},
                "body": json.dumps({"version": 1, "job_id": self.job_id, "kind": "probe"}),
                "performed_via_github_app": (
                    {"id": next(iter(self.config.allowed_app_ids))}
                    if self.config.allowed_app_ids else None
                ),
            }])
        if path.startswith(base + "/issues/comments/") and request.get_method() == "PATCH":
            comment_id = int(path.rsplit("/", 1)[-1])
            comment = next(c for comments in self.comments.values() for c in comments
                           if c["id"] == comment_id)
            comment["body"] = json.loads(request.data)["body"]
            if comment in self.comments[self.config.heartbeat_issue]:
                self.heartbeats.append(json.loads(comment["body"]))
            return self.response(comment)
        for issue_number, comments in self.comments.items():
            if path != f"{base}/issues/{issue_number}/comments":
                continue
            if request.get_method() == "GET":
                return self.response(comments)
            if request.get_method() == "POST":
                body = json.loads(request.data)["body"]
                comment = {
                    "id": 100 * issue_number + len(comments) + 1,
                    "user": {"id": self.config.reporter_user_id},
                    "body": body,
                }
                comments.append(comment)
                if issue_number == self.config.heartbeat_issue:
                    self.heartbeats.append(json.loads(body))
                if json.loads(body).get("state") == "succeeded":
                    self.stop.set()
                return self.response(comment)
        raise AssertionError(f"unhandled fixture request: {request.get_method()} {path}")

    @staticmethod
    def response(value):
        return io.BytesIO(json.dumps(value).encode("utf-8"))


class IntegrationTests(unittest.TestCase):
    def test_two_fictional_queues_and_completed_replay(self):
        for number in (401, 502):
            with self.subTest(repository_id=number), tempfile.TemporaryDirectory() as directory:
                self.exercise_queue(number, Path(directory))

    def test_shared_reporter_queue_and_completed_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            self.exercise_queue(603, Path(directory), shared_reporter=True)

    def exercise_queue(self, number, directory, shared_reporter=False):
        config = ControllerConfig(
            "fictional-team", f"fixture-{number}", number, 1, number + 1,
            frozenset({number + 1 if shared_reporter else number + 2}),
            frozenset({number + 3}) if shared_reporter else None,
            state_dir=directory, poll_seconds=0,
        )
        stop = threading.Event()
        fixture = QueueFixture(config, f"fixture-canary-{number}",
                               f"00000000-0000-4000-8000-{number:012d}", stop)
        operations = []

        def worker(_socket, operation, payload, timeout):
            operations.append(operation)
            if len(operations) > 40:
                raise AssertionError("fixture controller did not reach a terminal result")
            if operation == "ready":
                return {"ready": True}
            if operation == "create_thread":
                return {"thread_id": "thread-fixture"}
            if operation == "dispatch":
                self.assertEqual(payload, {"thread_id": "thread-fixture"})
                return {"turn_id": "turn-fixture"}
            if operation == "inspect":
                self.assertEqual(payload, {"thread_id": "thread-fixture", "turn_id": "turn-fixture"})
                return {"state": "succeeded", "completed": True, "marker_verified": True,
                        "turn_id": "turn-fixture", "reason": None}
            raise AssertionError(f"unhandled worker operation: {operation}")

        controller.initialize(config)
        with patch("connector.adapters.github.urllib.request.build_opener", return_value=fixture), \
                patch("connector.adapters.ipc.call", side_effect=worker):
            controller.run(config, fixture.token, stop)
            stop.clear()
            fixture.stop_on_poll = True
            controller.run(config, fixture.token, stop)

        events = [json.loads(comment["body"]) for comment in fixture.comments[10]]
        self.assertEqual({event["state"] for event in events}, {"accepted", "running", "succeeded"})
        self.assertEqual(len(events), 3)
        terminal = next(event for event in events if event["state"] == "succeeded")
        self.assertEqual(terminal["job_id"], fixture.job_id)
        self.assertEqual(terminal["turn_id"], "turn-fixture")
        self.assertEqual(terminal["result_code"], protocol.PROBE_MARKER)
        self.assertNotIn(fixture.token, repr(fixture.comments))
        self.assertEqual(operations.count("dispatch"), 1)
        self.assertEqual(len(fixture.comments[config.heartbeat_issue]), 1)
        self.assertEqual([heartbeat["busy"] for heartbeat in fixture.heartbeats], [False, True, False])
        for heartbeat in fixture.heartbeats:
            self.assertEqual(set(heartbeat), {"protocol", "timestamp", "ready", "busy"})
            self.assertEqual(heartbeat["protocol"], "codex-dot-connector-heartbeat-v1")
            self.assertIs(heartbeat["ready"], True)
            self.assertIs(type(heartbeat["busy"]), bool)
            self.assertTrue(heartbeat["timestamp"].endswith("Z"))
            self.assertEqual(datetime.fromisoformat(heartbeat["timestamp"]).utcoffset(), timedelta(0))


class SharedReporterProvenanceTests(unittest.TestCase):
    def setUp(self):
        self.config = ControllerConfig("team", "queue", 1, 2, 42,
                                       frozenset({42}), frozenset({9}))
        self.client = Mock()
        self.client.repository_visibility.return_value = (1, True)
        self.queue = GitHubQueue(self.client, self.config)

    def test_requests_require_both_attributions(self):
        issue = {
            "number": 10, "state": "open", "title": protocol.REQUEST_TITLE_PREFIX + " test",
            "user": {"id": 42},
            "body": '{"version":1,"job_id":"01234567-89ab-4cde-8fab-0123456789ab","kind":"probe"}',
        }
        for metadata, reason in (
            ({}, "unauthorized_app"),
            ({"performed_via_github_app": None}, "unauthorized_app"),
            ({"performed_via_github_app": {"id": 10}}, "unauthorized_app"),
            ({"performed_via_github_app": {"id": "9"}}, "unauthorized_app"),
            ({"performed_via_github_app": {"id": 9}, "user": {"id": 43}}, "unauthorized_author"),
            ({"performed_via_github_app": {"id": 9}}, None),
        ):
            with self.subTest(metadata=metadata):
                self.client.open_issues.return_value = [issue | metadata]
                candidate, = self.queue.candidates()
                self.assertEqual(candidate.rejection_reason, reason)

    def test_reporter_comments_require_direct_attribution_and_matching_user(self):
        body = '{"event_id":"fixture"}'
        direct = {"body": body, "user": {"id": 42}, "performed_via_github_app": None}
        for comment in (
            direct | {"performed_via_github_app": {"id": 9}},
            direct | {"performed_via_github_app": {"id": 10}},
            direct | {"performed_via_github_app": {}},
            direct | {"user": {"id": 43}},
        ):
            with self.subTest(comment=comment):
                self.client.create_comment.reset_mock()
                self.client.comments.return_value = [comment]
                self.client.create_comment.return_value = comment
                self.assertFalse(self.queue.deliver(10, body))
                self.client.create_comment.assert_called_once_with(10, body)
        self.client.comments.return_value = [direct]
        self.client.create_comment.reset_mock()
        self.assertTrue(self.queue.deliver(10, body))
        self.client.create_comment.assert_not_called()

    def test_app_attributed_heartbeat_is_not_reused(self):
        def app_comment(body):
            return {"id": 1, "user": {"id": 42}, "body": body,
                    "performed_via_github_app": {"id": 9}}

        self.client.comments.return_value = [
            app_comment('{"protocol":"codex-dot-connector-heartbeat-v1"}')
        ]
        self.client.create_comment.side_effect = lambda _issue, body: app_comment(body)
        with self.assertRaisesRegex(QueueError, "heartbeat was not authored"):
            self.queue.heartbeat(ready=True, busy=False)
        self.client.update_comment.assert_not_called()
        self.client.create_comment.assert_called_once()
