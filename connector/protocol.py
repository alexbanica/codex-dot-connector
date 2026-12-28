"""Strict request and status protocol for the GitHub issue queue."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import datetime
import json
import re
from typing import Any, Mapping
from uuid import UUID


REQUEST_TITLE_PREFIX = "codex-dot-probe:"
PROBE_MARKER = "CODEX_DOT_PROBE_OK"
MAX_REQUEST_BYTES = 4096
REQUEST_FIELDS = frozenset({"version", "job_id", "kind"})
STATES = frozenset({"accepted", "running", "succeeded", "failed", "rejected", "indeterminate"})
RESULT_CODES = frozenset({PROBE_MARKER, "execution_failed", "execution_indeterminate", "request_rejected"})
EVIDENCE_CODES = frozenset({"app_server_completed", "marker_verified", "turn_id_recorded"})
REJECTION_CODES = frozenset({"invalid_body", "invalid_schema", "unsupported_version", "unsupported_kind", "unauthorized_author", "unauthorized_app", "pull_request", "duplicate_job_id", "issue_not_open"})
EXECUTION_REASON_CODES = frozenset({
    "worker_unavailable", "evidence_unavailable", "marker_mismatch",
    "tool_attempt", "turn_failed", "timeout",
})
_OPAQUE_ID = re.compile(r"[A-Za-z0-9][A-Za-z0-9_-]{0,127}")
_UUID_V4 = re.compile(r"^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$")


def valid_execution_id(value: str) -> bool:
    return _OPAQUE_ID.fullmatch(value) is not None


class ProtocolError(ValueError):
    """A protocol error carrying a safe, bounded reason code."""

    def __init__(self, code: str):
        if code not in REJECTION_CODES:
            raise ValueError("unknown protocol error code")
        self.code = code
        super().__init__(code)


@dataclass(frozen=True)
class JobRequest:
    version: int
    job_id: str
    kind: str


def _unique_object(pairs: list[tuple[str, Any]]) -> dict[str, Any]:
    result: dict[str, Any] = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError("invalid_schema")
        result[key] = value
    return result


def _decode_body(body: str | bytes) -> dict[str, Any]:
    if isinstance(body, bytes):
        if len(body) > MAX_REQUEST_BYTES:
            raise ProtocolError("invalid_body")
        try:
            body = body.decode("utf-8", errors="strict")
        except UnicodeDecodeError as exc:
            raise ProtocolError("invalid_body") from exc
    elif isinstance(body, str):
        try:
            if len(body.encode("utf-8")) > MAX_REQUEST_BYTES:
                raise ProtocolError("invalid_body")
        except UnicodeEncodeError as exc:
            raise ProtocolError("invalid_body") from exc
    else:
        raise ProtocolError("invalid_body")
    try:
        value = json.loads(body, object_pairs_hook=_unique_object)
    except ProtocolError:
        raise
    except (ValueError, RecursionError) as exc:
        raise ProtocolError("invalid_body") from exc
    if not isinstance(value, dict):
        raise ProtocolError("invalid_schema")
    return value


def rejection_job_id(body: Any) -> str | None:
    try:
        job_id = _decode_body(body).get("job_id")
    except ProtocolError:
        return None
    return job_id if isinstance(job_id, str) and _UUID_V4.fullmatch(job_id) else None


def parse_job_body(body: str | bytes) -> JobRequest:
    """Parse the complete bounded request body, rejecting ambiguous JSON."""
    value = _decode_body(body)
    if set(value) != REQUEST_FIELDS:
        raise ProtocolError("invalid_schema")
    version = value["version"]
    if type(version) is not int:
        raise ProtocolError("invalid_schema")
    if version != 1:
        raise ProtocolError("unsupported_version")
    job_id = value["job_id"]
    if not isinstance(job_id, str) or not _UUID_V4.fullmatch(job_id):
        raise ProtocolError("invalid_schema")
    try:
        if str(UUID(job_id)) != job_id:
            raise ProtocolError("invalid_schema")
    except ValueError as exc:
        raise ProtocolError("invalid_schema") from exc
    kind = value["kind"]
    if kind != "probe":
        raise ProtocolError("unsupported_kind")
    return JobRequest(version=1, job_id=job_id, kind=kind)


def validate_issue(
    issue: Mapping[str, Any],
    allowed_user_ids: set[int] | frozenset[int],
    allowed_app_ids: set[int] | frozenset[int] | None = None,
) -> JobRequest:
    """Validate candidate metadata and request body without trusting title/body edits."""
    if "pull_request" in issue:
        raise ProtocolError("pull_request")
    if issue.get("state") != "open":
        raise ProtocolError("issue_not_open")
    title = issue.get("title")
    if not isinstance(title, str) or not title.startswith(REQUEST_TITLE_PREFIX):
        raise ProtocolError("invalid_schema")
    user = issue.get("user")
    author_id = user.get("id") if isinstance(user, Mapping) else None
    if type(author_id) is not int or author_id not in allowed_user_ids:
        raise ProtocolError("unauthorized_author")
    if allowed_app_ids is not None:
        app = issue.get("performed_via_github_app")
        app_id = app.get("id") if isinstance(app, Mapping) else None
        if type(app_id) is not int or app_id not in allowed_app_ids:
            raise ProtocolError("unauthorized_app")
    body = issue.get("body")
    if not isinstance(body, (str, bytes)):
        raise ProtocolError("invalid_body")
    return parse_job_body(body)


def build_status_event(
    *,
    producer: str,
    timestamp: str,
    event_id: str,
    job_id: str | None,
    state: str,
    thread_id: str | None = None,
    result_code: str | None = None,
    reason_code: str | None = None,
    turn_id: str | None = None,
    evidence_codes: tuple[str, ...] | list[str] = (),
) -> dict[str, Any]:
    """Build a status-only envelope from allowlisted fields."""
    if not isinstance(producer, str) or not _OPAQUE_ID.fullmatch(producer):
        raise ValueError("invalid producer")
    if not isinstance(timestamp, str) or not _valid_utc_timestamp(timestamp):
        raise ValueError("invalid timestamp")
    if not isinstance(event_id, str) or not _UUID_V4.fullmatch(event_id):
        raise ValueError("invalid event_id")
    if job_id is not None and (not isinstance(job_id, str) or not _UUID_V4.fullmatch(job_id)):
        raise ValueError("invalid job_id")
    if not isinstance(state, str) or state not in STATES:
        raise ValueError("invalid state")
    for identifier in (thread_id, turn_id):
        if identifier is not None and (not isinstance(identifier, str) or not _OPAQUE_ID.fullmatch(identifier)):
            raise ValueError("invalid execution identifier")
    if result_code is not None and (not isinstance(result_code, str) or result_code not in RESULT_CODES):
        raise ValueError("invalid result_code")
    if reason_code is not None and (
        not isinstance(reason_code, str)
        or reason_code not in (REJECTION_CODES if state == "rejected" else EXECUTION_REASON_CODES)
    ):
        raise ValueError("invalid reason_code")
    if not isinstance(evidence_codes, (tuple, list)):
        raise ValueError("invalid evidence_codes")
    codes = tuple(evidence_codes)
    if any(not isinstance(code, str) or code not in EVIDENCE_CODES for code in codes):
        raise ValueError("invalid evidence_codes")
    if len(codes) != len(set(codes)):
        raise ValueError("invalid evidence_codes")
    envelope: dict[str, Any] = {
        "version": 1,
        "producer": producer,
        "timestamp": timestamp,
        "event_id": event_id,
        "state": state,
        "evidence_codes": list(codes),
    }
    if job_id is not None:
        envelope["job_id"] = job_id
    if thread_id is not None:
        envelope["thread_id"] = thread_id
    if turn_id is not None:
        envelope["turn_id"] = turn_id
    if result_code is not None:
        envelope["result_code"] = result_code
    if reason_code is not None:
        envelope["reason_code"] = reason_code
    return envelope


def serialize_status(envelope: Mapping[str, Any]) -> str:
    """Serialize an already-built envelope into deterministic compact JSON."""
    return json.dumps(dict(envelope), ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def _valid_utc_timestamp(value: str) -> bool:
    try:
        parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
    except ValueError:
        return False
    return parsed.tzinfo is not None and parsed.utcoffset() is not None and parsed.utcoffset().total_seconds() == 0
