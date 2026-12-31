"""GitHub admission and event transport for persistent-session commands."""

from __future__ import annotations

from collections.abc import Callable, Iterator

from ..config import ControllerConfig
from ..domain.sessions import Candidate
from . import protocol_v2
from .github import CommentHistoryUnavailable, GitHubClient, GitHubError

TITLE_PREFIX = "codex-dot-session:"


class SessionQueue:
    def __init__(self, client: GitHubClient, config: ControllerConfig) -> None:
        self.client, self.config = client, config
        self._offset = 0

    def candidates(self, seen: Callable[[int], bool]) -> Iterator[Candidate]:
        if not self.config.v2_enabled:
            return
        self._require_private()
        issues = self.client.open_issues(TITLE_PREFIX)
        # Bound GraphQL work, rotating past unavailable issues as well as
        # completed ones. Each candidate is still checked against the ledger.
        offset = self._offset % max(1, len(issues))
        remaining = 20
        for index in range(len(issues)):
            issue = issues[(offset + index) % len(issues)]
            number = issue.get("number")
            if type(number) is not int or number <= 0 or number == self.config.heartbeat_issue:
                continue
            if seen(number):
                continue
            # REST creator/App provenance is authoritative; never admit PR-shaped issues.
            author = issue.get("user")
            app = issue.get("performed_via_github_app")
            if issue.get("repository_url", self.client.base) != self.client.base:
                continue
            if "pull_request" in issue:
                yield Candidate(number, reason="pull_request")
                continue
            author_id = author.get("id") if isinstance(author, dict) else None
            app_id = app.get("id") if isinstance(app, dict) else None
            if type(author_id) is not int or author_id not in self.config.allowed_user_ids:
                yield Candidate(number, reason="unauthorized_author")
                continue
            if type(app_id) is not int or not self.config.allowed_app_ids or app_id not in self.config.allowed_app_ids:
                yield Candidate(number, reason="unauthorized_app")
                continue
            if issue.get("state") != "open":
                yield Candidate(number, reason="issue_not_open")
                continue
            node_id = issue.get("node_id")
            if not isinstance(node_id, str) or not node_id:
                # Missing provider evidence is retriable and cannot block other commands.
                continue
            if remaining == 0:
                self._offset = offset + index
                return
            remaining -= 1
            try:
                graph = self.client.issue_original_content(number, node_id)
            except GitHubError:
                continue
            if (issue.get("title") != graph["title"] or issue.get("body") != graph["body"]
                    or graph["lastEditedAt"] is not None or graph["timelineItems"]["totalCount"] != 0):
                yield Candidate(number, reason="edited_issue")
                continue
            if not graph["title"].startswith(TITLE_PREFIX):
                continue
            try:
                command = protocol_v2.parse_command(issue["body"])
            except protocol_v2.ProtocolError as error:
                yield Candidate(number, reason=error.code)
            else:
                yield Candidate(number, command=command)
        self._offset = 0

    def deliver(self, number: int, body: str) -> bool:
        if not isinstance(body, str) or len(body.encode("utf-8")) > protocol_v2.MAX_EVENT_BYTES:
            return False
        self._require_private()
        try:
            for comment in self.client.comments(number):
                if _matches(comment, body, self.config):
                    return True
            self._require_private()
            if self.client.authenticated_user_id() != self.config.reporter_user_id:
                raise GitHubError("GitHub credential does not belong to configured reporter")
            created = self.client.create_comment(number, body)
            return _matches(created, body, self.config)
        except CommentHistoryUnavailable:
            return False
        except GitHubError as error:
            if error.status in {404, 410, 422}:
                return False
            raise

    def _require_private(self) -> None:
        repo_id, private = self.client.repository_visibility()
        if repo_id != self.config.repository_id or private is not True:
            raise GitHubError("GitHub repository identity or privacy could not be verified")


def _matches(comment: dict, body: str, config: ControllerConfig) -> bool:
    user = comment.get("user")
    return (isinstance(user, dict) and type(user.get("id")) is int
            and user["id"] == config.reporter_user_id and comment.get("body") == body
            and (not config.shares_reporter_identity or comment.get("performed_via_github_app") is None))
