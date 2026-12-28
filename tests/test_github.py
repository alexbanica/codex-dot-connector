import json
import unittest
import urllib.error
from unittest.mock import Mock, patch

from connector.adapters.github import GitHubClient, GitHubError


class Response:
    def __init__(self, value):
        self.payload = json.dumps(value).encode()

    def __enter__(self):
        return self

    def __exit__(self, *_):
        return False

    def read(self, limit):
        return self.payload


class GitHubAPITests(unittest.TestCase):
    def setUp(self):
        self.client = GitHubClient("owner", "repo", "secret-token", timeout=1)

    def test_repository_identity_requires_exact_types(self):
        opener = Mock()
        opener.open.side_effect = [Response({"id": 17, "private": True, "visibility": "private"}),
                                   Response({"id": "17", "private": 1})]
        with patch("connector.adapters.github.urllib.request.build_opener", return_value=opener):
            self.assertEqual(self.client.repository_visibility(), (17, True))
            with self.assertRaises(GitHubError):
                self.client.repository_visibility()

    def test_issue_pages_are_bounded_and_filter_title_prefix(self):
        with patch.object(self.client, "_request", return_value=[
            {"number": 1, "title": "codex-dot-probe: one"},
            {"number": 2, "title": "ordinary"},
        ]) as request:
            self.assertEqual([item["number"] for item in self.client.open_issues("codex-dot-probe:")], [1])
        self.assertIn("per_page=100", request.call_args.args[1])

    def test_ambiguous_comment_write_is_not_retried(self):
        opener = Mock()
        error = urllib.error.HTTPError("https://api.github.com", 503, "down", {}, None)
        opener.open.side_effect = error
        with patch("connector.adapters.github.urllib.request.build_opener", return_value=opener):
            with self.assertRaises(GitHubError):
                self.client.create_comment(12, "status")
        self.assertEqual(opener.open.call_count, 1)

    def test_redirect_is_refused_without_following_it(self):
        opener = Mock()
        error = urllib.error.HTTPError("https://api.github.com", 302, "redirect",
                                       {"Location": "https://attacker.invalid/collect"}, None)
        opener.open.side_effect = error
        with patch("connector.adapters.github.urllib.request.build_opener", return_value=opener):
            with self.assertRaises(GitHubError):
                self.client.create_comment(12, "status")
        self.assertEqual(opener.open.call_count, 1)


if __name__ == "__main__":
    unittest.main()
