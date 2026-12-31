"""GitHub Issues boundary for probe requests, status events and heartbeat."""

from __future__ import annotations

import json
from collections.abc import Iterator
from datetime import datetime, timezone
from typing import Any

from ..config import ControllerConfig
from . import protocol
from .github import CommentHistoryUnavailable, GitHubClient, GitHubError
from ..domain.lifecycle import IssueCandidate, StatusEvent


_HEARTBEAT_MARKER = "codex-dot-connector-heartbeat-v1"
_PRODUCER = "codex-dot-connector-v1"


class QueueError(RuntimeError):
    """The configured GitHub queue identity or heartbeat could not be verified."""


class GitHubQueue:
    """Translate GitHub issue and comment payloads at the application boundary."""

    def __init__(self, client: GitHubClient, config: ControllerConfig) -> None:
        self.client = client
        self.config = config

    def verify_reporter(self) -> None:
        self._require_private()
        if self.client.authenticated_user_id() != self.config.reporter_user_id:
            raise QueueError("GitHub credential does not belong to configured reporter")

    def candidates(self) -> Iterator[IssueCandidate]:
        self._require_private()
        for issue in self.client.open_issues(protocol.REQUEST_TITLE_PREFIX):
            number = issue.get("number")
            if (type(number) is not int or number <= 0
                    or number == self.config.heartbeat_issue):
                continue
            try:
                request = protocol.validate_issue(
                    issue, self.config.allowed_user_ids, self.config.allowed_app_ids
                )
            except protocol.ProtocolError as error:
                yield IssueCandidate(
                    number, protocol.rejection_job_id(issue.get("body")), error.code
                )
                continue
            yield IssueCandidate(number, request.job_id)

    def heartbeat(self, ready: bool, busy: bool) -> None:
        body = json.dumps(
            {
                "protocol": _HEARTBEAT_MARKER,
                "timestamp": _timestamp(),
                "ready": ready,
                "busy": busy,
            },
            separators=(",", ":"),
            sort_keys=True,
        )
        self._require_private()
        comments = self.client.comments(self.config.heartbeat_issue)
        for comment in comments:
            envelope = _owned_envelope(comment, self.config)
            if envelope is not None and envelope.get("protocol") == _HEARTBEAT_MARKER:
                comment_id = comment.get("id")
                if type(comment_id) is int and comment_id > 0:
                    self._require_private()
                    updated = self.client.update_comment(comment_id, body)
                    if (self.config.shares_reporter_identity
                            and _owned_envelope(updated, self.config) != json.loads(body)):
                        raise QueueError("heartbeat update did not verify as a reporter comment")
                    return
        self._require_private()
        created = self.client.create_comment(self.config.heartbeat_issue, body)
        if _owned_envelope(created, self.config) != json.loads(body):
            raise QueueError("heartbeat was not authored by configured reporter")

    def deliver(self, issue_number: int, body: str) -> bool:
        expected = json.loads(body)
        self._require_private()
        try:
            comments = self.client.comments(issue_number)
            if any(
                _owned_envelope(comment, self.config) == expected
                for comment in comments
            ):
                return True
            self._require_private()
            created = self.client.create_comment(issue_number, body)
            return _owned_envelope(created, self.config) == expected
        except CommentHistoryUnavailable:
            return False
        except GitHubError as error:
            if error.status in {404, 410, 422}:
                return False
            raise

    def _require_private(self) -> None:
        repository_id, private = self.client.repository_visibility()
        if private is not True or repository_id != self.config.repository_id:
            raise QueueError("repository privacy or identity could not be verified")


def encode_status(event: StatusEvent, event_id: str) -> str:
    """Build and serialize a validated V1 status event with legacy timestamp precision."""
    envelope = protocol.build_status_event(
        producer=_PRODUCER,
        timestamp=_timestamp(),
        event_id=event_id,
        job_id=event.job_id,
        state=event.state.value,
        thread_id=event.thread_id,
        turn_id=event.turn_id,
        result_code=event.result_code,
        evidence_codes=event.evidence_codes,
        reason_code=event.reason_code,
    )
    return protocol.serialize_status(envelope)


def _owned_envelope(comment: dict[str, Any], config: ControllerConfig) -> dict[str, Any] | None:
    author = comment.get("user")
    author_id = author.get("id") if isinstance(author, dict) else None
    if type(author_id) is not int or author_id != config.reporter_user_id:
        return None
    if config.shares_reporter_identity and comment.get("performed_via_github_app") is not None:
        return None
    body = comment.get("body")
    if not isinstance(body, str) or len(body) > 4096:
        return None
    try:
        value = json.loads(body)
    except (ValueError, RecursionError):
        return None
    return value if isinstance(value, dict) else None


def _timestamp() -> str:
    return datetime.now(timezone.utc).replace(microsecond=0).isoformat().replace("+00:00", "Z")
