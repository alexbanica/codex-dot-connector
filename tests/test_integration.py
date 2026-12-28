"""Two fictional queues through the controller, GitHub client and durable ledger."""

import io
import json
import tempfile
import threading
import unittest
from datetime import datetime, timedelta
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlsplit

from connector import controller
from connector.adapters import protocol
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

    def exercise_queue(self, number, directory):
        config = ControllerConfig(
            "fictional-team", f"fixture-{number}", number, 1, number + 1,
            frozenset({number + 2}), state_dir=directory, poll_seconds=0,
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
