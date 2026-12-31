import unittest
from unittest.mock import Mock

from connector.adapters.github import GitHubClient, GitHubError
from connector.adapters.queue_v2 import SessionQueue
from connector.config import ControllerConfig


class SessionQueueTests(unittest.TestCase):
    def setUp(self):
        self.config = ControllerConfig("owner", "repo", 7, 1, 10, frozenset({11}),
                                       frozenset({12}), v2_enabled=True)
        self.client = Mock()
        self.client.base = "https://api.github.com/repos/owner/repo"
        self.client.repository_visibility.return_value = (7, True)
        self.queue = SessionQueue(self.client, self.config)

    def issue(self, number=2):
        return {"number": number, "node_id": "I_2", "title": "codex-dot-session: run",
                "body": '{"version":2,"kind":"list","command_id":"11111111-1111-4111-8111-111111111111"}',
                "state": "open", "user": {"id": 11},
                "performed_via_github_app": {"id": 12}}

    def test_graphql_original_issue_admitted_and_prior_issue_skipped(self):
        self.client.open_issues.return_value = [self.issue()]
        self.client.issue_original_content.return_value = {
            "id": "I_2", "title": "codex-dot-session: run", "body": self.issue()["body"],
            "lastEditedAt": None, "timelineItems": {"totalCount": 0},
        }
        self.assertEqual(list(self.queue.candidates(lambda n: True)), [])
        self.client.issue_original_content.assert_not_called()
        result = list(self.queue.candidates(lambda n: False))
        self.assertEqual(result[0].issue_number, 2)
        self.assertEqual(result[0].command.kind, "list")

    def test_missing_node_identity_and_content_edit_fail_closed(self):
        issue = self.issue()
        issue.pop("node_id")
        self.client.open_issues.return_value = [issue]
        self.assertEqual(list(self.queue.candidates(lambda n: False)), [])
        issue["node_id"] = "I_2"
        self.client.open_issues.return_value = [issue]
        self.client.issue_original_content.return_value = {
            "id": "I_2", "title": issue["title"], "body": issue["body"],
            "lastEditedAt": "2026-12-29T00:00:00Z",
        }
        self.assertEqual(list(self.queue.candidates(lambda n: False))[0].reason, "edited_issue")

    def test_any_pull_request_marker_is_rejected(self):
        issue = self.issue()
        issue["pull_request"] = None
        self.client.open_issues.return_value = [issue]
        self.assertEqual(list(self.queue.candidates(lambda n: False))[0].reason, "pull_request")


    def test_graphql_errors_and_rename_history(self):
        client = GitHubClient("owner", "repo", "fictional")
        issue = self.issue()
        graph = dict(id=issue["node_id"], title=issue["title"], body=issue["body"],
                     lastEditedAt=None, timelineItems={"totalCount": 1})
        client._request = Mock()
        self.client.open_issues.return_value = [issue]
        self.client.issue_original_content = client.issue_original_content
        for data in ({"errors": [{}]}, {"data": None}, {"data": {"repository": {"issue": {}}}},
                     {"data": {"repository": {"issue": graph | {"id": "other"}}}}):
            client._request.return_value = data
            self.assertEqual(list(self.queue.candidates(lambda n: False)), [])
        client._request.return_value = {"data": {"repository": {"issue": graph}}}
        self.assertEqual(next(self.queue.candidates(lambda n: False)).reason, "edited_issue")

    def test_reporter_and_repository_must_match(self):
        self.client.comments.return_value = []
        self.client.authenticated_user_id.return_value = 10
        body = '{"event_id":"fixture"}'
        comment = {"user": {"id": 10}, "body": body}
        self.client.create_comment.return_value = comment
        self.assertTrue(self.queue.deliver(2, body))
        self.client.authenticated_user_id.return_value = 12
        with self.assertRaises(GitHubError):
            self.queue.deliver(2, body)
        for identity in ((7, False), (8, True)):
            self.client.repository_visibility.return_value = identity
            with self.assertRaises(GitHubError):
                self.queue.deliver(2, body)
        self.client.create_comment.assert_called_once()

    def test_shared_reporter_app_comments_do_not_acknowledge(self):
        from dataclasses import replace
        queue = SessionQueue(self.client, replace(self.config, reporter_user_id=11))
        body = "a" * 5000
        self.client.authenticated_user_id.return_value = 11
        direct = {"body": body, "user": {"id": 11}}
        app = direct | {"performed_via_github_app": {"id": 12}}
        self.client.comments.return_value = [app]
        self.client.create_comment.return_value = app
        self.assertFalse(queue.deliver(2, body))
        self.client.comments.return_value = [direct]
        self.assertTrue(queue.deliver(2, body))
        self.client.create_comment.assert_called_once()

    def test_incomplete_issue_history_does_not_block_other_outbox(self):
        from connector.adapters.github import CommentHistoryUnavailable
        from connector.adapters.queue import GitHubQueue
        self.client.comments.side_effect = [CommentHistoryUnavailable("page cap"), []]
        self.client.authenticated_user_id.return_value = 10
        body = '{"event_id":"fixture"}'
        self.client.create_comment.return_value = {"user": {"id": 10}, "body": body}
        self.assertFalse(GitHubQueue(self.client, self.config).deliver(2, body))
        self.assertTrue(self.queue.deliver(3, body))
        self.client.create_comment.assert_called_once_with(3, body)

    def test_graphql_budget_rotates_past_unavailable_evidence(self):
        issues = [self.issue(n) for n in range(2, 24)]
        self.client.open_issues.return_value = issues
        self.client.issue_original_content.side_effect = GitHubError("unavailable")
        for _ in range(2):
            self.assertFalse(list(self.queue.candidates(lambda _: False)))
        calls = self.client.issue_original_content.call_args_list
        self.assertEqual(len(calls), 40)
        self.assertEqual(calls[20].args[0], 22)
