"""Strict bounded V3 command and event codec."""

import json
import re
from dataclasses import asdict
from datetime import datetime

from ..domain.v3 import COMMAND_KINDS, Command

MAX_COMMAND_BYTES = 8192
MAX_EVENT_BYTES = 32768
MAX_TEXT_BYTES = 2048
UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
HEX_RE = re.compile(r"[0-9a-f]{64}")
_FIELDS = {
    "assign": {"role", "repository_id", "revision"},
    "assignments": set(), "sessions": {"assignment_id"}, "inspect": {"assignment_id"},
    "followup": {"assignment_id", "session_id", "instruction"},
    "respond": {"assignment_id", "session_id", "correlation_id", "instruction"},
    "interrupt": {"assignment_id", "session_id", "turn_id"}, "result": {"assignment_id"},
    "approve_spec": {"assignment_id", "correlation_id", "artifact_digest", "grant_revision"},
    "approve_plan": {"assignment_id", "correlation_id", "artifact_digest", "spec_digest", "grant_revision"},
}
_REQUIRED = {
    "assign": {"role", "repository_id", "revision"}, "assignments": set(),
    "sessions": {"assignment_id"}, "inspect": {"assignment_id"},
    "followup": {"assignment_id", "session_id", "instruction"},
    "respond": {"assignment_id", "session_id", "correlation_id", "instruction"},
    "interrupt": {"assignment_id", "session_id", "turn_id"}, "result": {"assignment_id"},
    "approve_spec": {"assignment_id", "correlation_id", "artifact_digest", "grant_revision"},
    "approve_plan": {"assignment_id", "correlation_id", "artifact_digest", "spec_digest", "grant_revision"},
}
_OPTIONAL = {"assign": {"instruction"}}
_BASE_FIELDS = {"kind", "command_id"}


class ProtocolError(ValueError):
    pass


def _pairs(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ProtocolError("duplicate key")
        result[key] = value
    return result


def _decode(raw, limit):
    if isinstance(raw, str):
        try:
            raw = raw.encode("utf-8")
        except UnicodeError as error:
            raise ProtocolError("invalid body") from error
    if not isinstance(raw, bytes) or len(raw) > limit:
        raise ProtocolError("invalid body")
    try:
        value = json.loads(raw.decode("utf-8"), object_pairs_hook=_pairs)
    except (UnicodeError, ValueError, RecursionError) as error:
        raise ProtocolError("invalid body") from error
    if not isinstance(value, dict):
        raise ProtocolError("invalid schema")
    return value


def _bounded_text(value):
    if not isinstance(value, str) or not value.strip():
        return False
    try:
        return len(value.encode("utf-8")) <= MAX_TEXT_BYTES
    except UnicodeError:
        return False


def parse_command(raw):
    value = _decode(raw, MAX_COMMAND_BYTES)
    version = value.pop("version", None)
    if type(version) is not int or version != 3:
        raise ProtocolError("unsupported version")
    kind = value.get("kind")
    if not isinstance(kind, str) or kind not in COMMAND_KINDS:
        raise ProtocolError("unsupported command")
    required = _BASE_FIELDS | _REQUIRED[kind]
    allowed = required | _OPTIONAL.get(kind, set())
    if not required <= value.keys() or value.keys() - allowed:
        raise ProtocolError("invalid schema")
    if not isinstance(value["command_id"], str) or not UUID_RE.fullmatch(value["command_id"]):
        raise ProtocolError("invalid command id")
    for name in ("assignment_id", "session_id", "correlation_id"):
        if name in value and (not isinstance(value[name], str) or not UUID_RE.fullmatch(value[name])):
            raise ProtocolError("invalid identifier")
    if "turn_id" in value and (not isinstance(value["turn_id"], str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value["turn_id"])):
        raise ProtocolError("invalid turn id")
    for name in ("artifact_digest", "spec_digest"):
        if name in value and (not isinstance(value[name], str) or not HEX_RE.fullmatch(value[name])):
            raise ProtocolError("invalid digest")
    for name in ("role", "repository_id", "revision", "instruction", "grant_revision"):
        if name in value and not _bounded_text(value[name]):
            raise ProtocolError("invalid text")
    if kind == "assign" and not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", value["revision"]):
        raise ProtocolError("invalid revision")
    return Command(**value)


def serialize_command(command: Command) -> str:
    value = {"version": 3, **{k: v for k, v in asdict(command).items() if v is not None}}
    body = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    parse_command(body)
    return body


def serialize_event(*, event_id, timestamp, sequence, assignment_id, state, repository_id,
                    starting_commit, summary=None, reason_code=None):
    if (not isinstance(event_id, str) or not UUID_RE.fullmatch(event_id)
            or not isinstance(assignment_id, str) or not UUID_RE.fullmatch(assignment_id)
            or type(sequence) is not int or sequence < 1
            or not isinstance(state, str)
            or state not in {"progress", "waiting", "blocked", "uncertain", "completed", "failed", "interrupted"}
            or not isinstance(timestamp, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", timestamp)
            or not _bounded_text(repository_id)
            or not isinstance(starting_commit, str)
            or not re.fullmatch(r"(?:[0-9a-f]{40}|[0-9a-f]{64})", starting_commit)
            or (reason_code is not None and (not isinstance(reason_code, str)
                or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", reason_code)))
            or (summary is not None and not _bounded_text(summary))):
        raise ProtocolError("invalid event")
    try:
        datetime.fromisoformat(timestamp.replace("Z", "+00:00"))
    except ValueError as error:
        raise ProtocolError("invalid event") from error
    data = {"version": 3, "producer": "codex-dot-connector-v3", "event_id": event_id,
            "timestamp": timestamp, "sequence": sequence, "assignment_id": assignment_id,
            "repository_id": repository_id, "starting_commit": starting_commit, "state": state}
    if summary is not None:
        data["summary"] = summary
    if reason_code is not None:
        data["reason_code"] = reason_code
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if len(body.encode()) > MAX_EVENT_BYTES:
        raise ProtocolError("event too large")
    return body


def parse_event(raw):
    value = _decode(raw, MAX_EVENT_BYTES)
    allowed = {"version", "producer", "event_id", "timestamp", "sequence", "assignment_id",
               "repository_id", "starting_commit", "state", "summary", "reason_code"}
    if (value.keys() - allowed or value.get("version") != 3
            or value.get("producer") != "codex-dot-connector-v3"):
        raise ProtocolError("invalid event")
    try:
        expected = serialize_event(
            event_id=value["event_id"], timestamp=value["timestamp"], sequence=value["sequence"],
            assignment_id=value["assignment_id"], state=value["state"], repository_id=value["repository_id"],
            starting_commit=value["starting_commit"], summary=value.get("summary"), reason_code=value.get("reason_code"),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ProtocolError("invalid event") from error
    canonical = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if canonical != expected:
        raise ProtocolError("invalid event")
    return value
