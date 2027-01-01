"""Verified private issue queue admission for V3 commands."""

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
import json

from ..domain.v3 import Candidate, issue_creation_time
from . import protocol_v3
from .github import CommentHistoryUnavailable, GitHubClient, GitHubError

TITLE_PREFIX = "codex-dot-v3:"


class V3Queue:
    def __init__(self, client: GitHubClient, config, *, cutover=None):
        self.client, self.config = client, config
        self.cutover = None if cutover is None else issue_creation_time(cutover)

    def candidates(self, seen=lambda _number: False) -> Iterator[Candidate]:
        if not self.config.v3.enabled:
            return
        self.verify_private()
        for issue in self.client.open_issues(TITLE_PREFIX):
            number = issue.get("number")
            if type(number) is not int or number <= 0 or number == self.config.heartbeat_issue or seen(number):
                continue
            if issue.get("repository_url", self.client.base) != self.client.base:
                continue
            if "pull_request" in issue:
                yield Candidate(number, reason="pull_request")
                continue
            author = issue.get("user")
            app = issue.get("performed_via_github_app")
            author_id = author.get("id") if isinstance(author, dict) else None
            app_id = app.get("id") if isinstance(app, dict) else None
            if type(author_id) is not int or author_id not in self.config.v3.operator_user_ids:
                yield Candidate(number, reason="unauthorized_author")
                continue
            if type(app_id) is not int or app_id not in self.config.v3.operator_app_ids:
                yield Candidate(number, reason="unauthorized_app")
                continue
            if issue.get("state") != "open":
                yield Candidate(number, reason="issue_not_open")
                continue
            node_id = issue.get("node_id")
            if not isinstance(node_id, str) or not node_id:
                continue
            try:
                original = self.client.issue_original_content(number, node_id)
            except GitHubError:
                continue
            if (issue.get("title") != original["title"] or issue.get("body") != original["body"]
                    or original["lastEditedAt"] is not None
                    or original["timelineItems"]["totalCount"] != 0
                    or not original["title"].startswith(TITLE_PREFIX)):
                yield Candidate(number, reason="edited_issue")
                continue
            creation = {}
            if self.cutover is not None:
                created_at = issue.get("created_at")
                try:
                    created = issue_creation_time(created_at)
                except ValueError:
                    yield Candidate(number, reason="unverified_issue_creation")
                    continue
                if original.get("id") != node_id or original.get("createdAt") != created_at:
                    yield Candidate(number, reason="unverified_issue_creation")
                    continue
                creation = {"issue_node_id": node_id, "issue_created_at": created_at}
                if created <= self.cutover:
                    yield Candidate(number, reason="pre_cutover", **creation)
                    continue
            try:
                command = protocol_v3.parse_command(issue["body"])
            except (KeyError, protocol_v3.ProtocolError):
                yield Candidate(number, reason="invalid_schema")
            else:
                yield Candidate(number, command=command, author_id=author_id, app_id=app_id, **creation)

    def heartbeat(self, *, controller, worker, inference, busy, interval):
        now = datetime.now(UTC).replace(microsecond=0)
        payload = {
            "version": 3, "producer": "codex-dot-connector-v3", "kind": "heartbeat",
            "timestamp": now.isoformat().replace("+00:00", "Z"),
            "expires_at": (now + timedelta(seconds=max(15, interval * 3))).isoformat().replace("+00:00", "Z"),
            "controller_ready": controller, "worker_ready": worker, "inference_ready": inference,
            "state": "degraded" if not (controller and worker and inference) else ("busy" if busy else "idle"),
        }
        body = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
        self.verify_reporter()
        try:
            owned = [comment["id"] for comment in self.client.comments(self.config.heartbeat_issue)
                     if type(comment.get("id")) is int and comment["id"] > 0
                     and _heartbeat_comment(comment, self.config)]
            self.verify_reporter()
            if owned:
                result = self.client.update_comment(max(owned), body)
            else:
                result = self.client.create_comment(self.config.heartbeat_issue, body)
            return _matches(result, body, self.config)
        except CommentHistoryUnavailable:
            return False

    def deliver(self, number: int, body: str) -> bool:
        if not isinstance(body, str) or len(body.encode("utf-8")) > protocol_v3.MAX_EVENT_BYTES:
            return False
        try:
            protocol_v3.parse_report(body)
        except protocol_v3.ProtocolError:
            return False
        self.verify_private()
        try:
            for comment in self.client.comments(number):
                if _matches(comment, body, self.config):
                    return True
            self.verify_private()
            if self.client.authenticated_user_id() != self.config.reporter_user_id:
                raise GitHubError("GitHub credential does not belong to configured reporter")
            return _matches(self.client.create_comment(number, body), body, self.config)
        except CommentHistoryUnavailable:
            return False
        except GitHubError as error:
            if error.status in {404, 410, 422}:
                return False
            raise

    def verify_private(self):
        identifier, private = self.client.repository_visibility()
        if identifier != self.config.repository_id or private is not True:
            raise GitHubError("GitHub repository identity or privacy could not be verified")

    def verify_reporter(self):
        self.verify_private()
        if self.client.authenticated_user_id() != self.config.reporter_user_id:
            raise GitHubError("GitHub credential does not belong to configured reporter")


def _matches(comment, body, config):
    user = comment.get("user")
    return (isinstance(user, dict) and type(user.get("id")) is int
            and user["id"] == config.reporter_user_id and comment.get("body") == body
            and (not config.shares_reporter_identity or comment.get("performed_via_github_app") is None))


def _heartbeat_comment(comment, config):
    body = comment.get("body")
    if not isinstance(body, str) or len(body) > 1024 or not _matches(comment, body, config):
        return False
    try:
        payload = json.loads(body)
    except (ValueError, RecursionError):
        return False
    return (isinstance(payload, dict) and type(payload.get("version")) is int and payload["version"] == 3
            and payload.get("producer") == "codex-dot-connector-v3" and payload.get("kind") == "heartbeat")
