import unittest
from types import SimpleNamespace
from unittest.mock import Mock
from uuid import uuid4

from connector.adapters.queue_v3 import V3Queue
from connector.config import V3Config


class QueueV3Tests(unittest.TestCase):
    def setUp(self):
        self.client = Mock()
        self.client.base = "https://api.github.com/repos/example/queue"
        self.client.repository_visibility.return_value = (7, True)
        self.config = SimpleNamespace(
            v3=V3Config(enabled=True, operator_user_ids=frozenset({4}), operator_app_ids=frozenset({9})),
            repository_id=7, heartbeat_issue=1, reporter_user_id=4, shares_reporter_identity=False,
        )

    def test_admits_verified_original_issue_with_provenance(self):
        body = '{"version":3,"kind":"assignments","command_id":"' + str(uuid4()) + '"}'
        issue = {"number": 12, "repository_url": self.client.base, "state": "open",
                 "user": {"id": 4}, "performed_via_github_app": {"id": 9}, "node_id": "I_1",
                 "title": "codex-dot-v3: command", "body": body}
        self.client.open_issues.return_value = [issue]
        self.client.issue_original_content.return_value = {"title": issue["title"], "body": body,
            "lastEditedAt": None, "timelineItems": {"totalCount": 0}}
        result = list(V3Queue(self.client, self.config).candidates())
        self.assertEqual(len(result), 1)
        self.assertEqual((result[0].author_id, result[0].app_id), (4, 9))

    def test_cutover_requires_matching_creation_identity_and_time(self):
        body = '{"version":3,"kind":"assignments","command_id":"' + str(uuid4()) + '"}'
        cutoff = "2027-01-01T10:00:00Z"
        fresh = "2027-01-01T10:00:01Z"
        issue = {"number": 12, "repository_url": self.client.base, "state": "open",
                 "user": {"id": 4}, "performed_via_github_app": {"id": 9}, "node_id": "I_1",
                 "title": "codex-dot-v3: command", "body": body}
        original = {"id": "I_1", "title": issue["title"], "body": body,
                    "lastEditedAt": None, "timelineItems": {"totalCount": 0}}
        cases = [
            (cutoff, cutoff, "pre_cutover"),
            (fresh, cutoff, "unverified_issue_creation"),
            (None, None, "unverified_issue_creation"),
            (fresh, fresh, None),
        ]
        for rest, graphql, reason in cases:
            with self.subTest(rest=rest, graphql=graphql):
                self.client.open_issues.return_value = [{**issue, "created_at": rest}]
                self.client.issue_original_content.return_value = {**original, "createdAt": graphql}
                result, = V3Queue(self.client, self.config, cutover=cutoff).candidates()
                self.assertEqual(result.reason, reason)
                if reason is None:
                    self.assertEqual((result.issue_node_id, result.issue_created_at), ("I_1", fresh))

    def test_heartbeat_updates_only_verified_reporter_and_expires(self):
        import json
        from datetime import UTC, datetime

        self.client.authenticated_user_id.return_value = 4
        self.client.comments.return_value = []
        self.client.create_comment.side_effect = lambda _, body: {"id": 8, "body": body, "user": {"id": 4}}
        self.client.update_comment.side_effect = lambda key, body: {"id": key, "body": body, "user": {"id": 4}}
        queue = V3Queue(self.client, self.config)
        self.assertTrue(queue.heartbeat(controller=True, worker=True, inference=True, busy=False, interval=15))
        issue, initial = self.client.create_comment.call_args.args
        self.assertEqual(issue, self.config.heartbeat_issue)
        payload = json.loads(initial)
        self.assertEqual(payload["state"], "idle")
        self.assertGreater(datetime.fromisoformat(payload["expires_at"]), datetime.now(UTC))
        self.client.comments.return_value = [
            {"id": 8, "body": initial, "user": {"id": 4}},
            {"id": 9, "body": initial, "user": {"id": 99}},
        ]
        for ready, expected in ((False, "degraded"), (True, "idle")):
            self.assertTrue(queue.heartbeat(controller=True, worker=ready, inference=True, busy=False, interval=15))
            key, body = self.client.update_comment.call_args.args
            self.assertEqual(key, 8)
            self.assertEqual(json.loads(body)["state"], expected)
            self.assertEqual(json.loads(body)["worker_ready"], ready)

    def test_disabled_queue_does_not_poll(self):
        self.config.v3 = V3Config()
        self.assertEqual(list(V3Queue(self.client, self.config).candidates()), [])
        self.client.open_issues.assert_not_called()


if __name__ == "__main__":
    unittest.main()
