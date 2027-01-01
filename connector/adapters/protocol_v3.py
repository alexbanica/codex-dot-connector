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
_REQUIRED = {
    "assign": {"role", "repository_id", "revision"}, "assignments": set(),
    "sessions": {"assignment_id"}, "inspect": {"assignment_id"},
    "followup": {"assignment_id", "session_id", "instruction"},
    "respond": {"assignment_id", "session_id", "correlation_id", "instruction"},
    "interrupt": {"assignment_id", "session_id", "turn_id"}, "result": {"assignment_id"},
}
_OPTIONAL = {"assign": {"instruction"}, "assignments": {"cursor"}, "sessions": {"cursor"}}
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
    if "cursor" in value and (not isinstance(value["cursor"], str)
                              or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", value["cursor"])):
        raise ProtocolError("invalid cursor")
    if "turn_id" in value and (not isinstance(value["turn_id"], str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value["turn_id"])):
        raise ProtocolError("invalid turn id")
    for name in ("role", "repository_id", "revision", "instruction"):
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
                    starting_commit, summary=None, reason_code=None, command_id=None,
                    session_id=None, turn_id=None, correlation_id=None):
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
    for field, identifier in (("command_id", command_id), ("session_id", session_id),
                              ("turn_id", turn_id), ("correlation_id", correlation_id)):
        if identifier is None:
            continue
        pattern = re.compile(r"[A-Za-z0-9_-]{1,128}") if field == "turn_id" else UUID_RE
        if not isinstance(identifier, str) or not pattern.fullmatch(identifier):
            raise ProtocolError("invalid event correlation")
        data[field] = identifier
    body = json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if len(body.encode()) > MAX_EVENT_BYTES:
        raise ProtocolError("event too large")
    return body


def parse_event(raw):
    value = _decode(raw, MAX_EVENT_BYTES)
    allowed = {"version", "producer", "event_id", "timestamp", "sequence", "assignment_id",
               "repository_id", "starting_commit", "state", "summary", "reason_code",
               "command_id", "session_id", "turn_id", "correlation_id"}
    if (value.keys() - allowed or value.get("version") != 3
            or value.get("producer") != "codex-dot-connector-v3"):
        raise ProtocolError("invalid event")
    try:
        expected = serialize_event(
            event_id=value["event_id"], timestamp=value["timestamp"], sequence=value["sequence"],
            assignment_id=value["assignment_id"], state=value["state"], repository_id=value["repository_id"],
            starting_commit=value["starting_commit"], summary=value.get("summary"), reason_code=value.get("reason_code"),
            command_id=value.get("command_id"), session_id=value.get("session_id"),
            turn_id=value.get("turn_id"), correlation_id=value.get("correlation_id"),
        )
    except (KeyError, TypeError, ValueError) as error:
        raise ProtocolError("invalid event") from error
    canonical = json.dumps(value, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
    if canonical != expected:
        raise ProtocolError("invalid event")
    return value


def parse_turn_outcome(raw):
    """Validate the single bounded worker outcome shape used by beta2."""
    value = _decode(raw, MAX_EVENT_BYTES)
    kind = value.get("kind")
    if kind == "result":
        if value.keys() != {"kind", "status", "summary", "evidence"}:
            raise ProtocolError("invalid result outcome")
        if (not isinstance(value["status"], str) or value["status"] not in {"complete", "partial"}
                or not _bounded_text(value["summary"])):
            raise ProtocolError("invalid result outcome")
        evidence = value["evidence"]
        if not isinstance(evidence, list) or len(evidence) > 100:
            raise ProtocolError("invalid result evidence")
        for item in evidence:
            if not isinstance(item, dict) or item.keys() - {"path", "start_line", "end_line"}:
                raise ProtocolError("invalid result evidence")
            path = item.get("path")
            if (not _bounded_text(path) or path.startswith("/") or any(ord(char) < 32 for char in path)
                    or "\\" in path or any(part in {"", ".", ".."} for part in path.split("/"))):
                raise ProtocolError("invalid evidence path")
            if "start_line" in item or "end_line" in item:
                start, end = item.get("start_line"), item.get("end_line")
                if type(start) is not int or type(end) is not int or start < 1 or end < start:
                    raise ProtocolError("invalid evidence range")
        return value
    if kind == "waiting":
        if value.keys() != {"kind", "question"} or not _bounded_text(value.get("question")):
            raise ProtocolError("invalid waiting outcome")
        return value
    if kind == "blocked":
        if (value.keys() != {"kind", "reason_code", "explanation"}
                or not isinstance(value.get("reason_code"), str)
                or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", value["reason_code"])
                or not _bounded_text(value.get("explanation"))):
            raise ProtocolError("invalid blocked outcome")
        return value
    raise ProtocolError("unsupported turn outcome")


def parse_report(raw):
    """Validate an assignment event or an identity-safe reply to a command."""
    value = _decode(raw, MAX_EVENT_BYTES)
    if "kind" not in value:
        return parse_event(raw)
    base = {"version", "producer", "event_id", "timestamp", "sequence",
            "command_id", "kind", "status"}
    if (not base <= value.keys() or type(value["version"]) is not int or value["version"] != 3
            or value["producer"] != "codex-dot-connector-v3"
            or not all(isinstance(value[key], str) and UUID_RE.fullmatch(value[key])
                       for key in ("event_id", "command_id"))
            or type(value["sequence"]) is not int or value["sequence"] < 1
            or not isinstance(value["timestamp"], str)
            or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", value["timestamp"])
            or not isinstance(value["kind"], str) or value["kind"] not in COMMAND_KINDS):
        raise ProtocolError("invalid command reply")
    try:
        datetime.fromisoformat(value["timestamp"].replace("Z", "+00:00"))
    except ValueError as error:
        raise ProtocolError("invalid reply timestamp") from error
    fields = value.keys() - base
    if value["status"] == "unavailable" and not fields:
        return value
    if value["status"] != "accepted":
        raise ProtocolError("invalid command reply status")
    kind = value["kind"]
    if kind in {"assignments", "sessions"}:
        if (fields not in ({"items"}, {"items", "cursor"})
                or not isinstance(value["items"], list) or len(value["items"]) > 20
                or ("cursor" in value and (not isinstance(value["cursor"], str)
                    or not re.fullmatch(r"[A-Za-z0-9_-]{1,256}", value["cursor"])))):
            raise ProtocolError("invalid query page")
        for item in value["items"]:
            _check_snapshot(item, session=kind == "sessions")
    elif kind == "inspect":
        if fields not in ({"assignment"}, {"assignment", "session"}):
            raise ProtocolError("invalid inspect reply")
        _check_snapshot(value["assignment"])
        if "session" in value:
            _check_snapshot(value["session"], session=True)
            keys = ("assignment_id", "repository_id", "starting_commit", "role")
            if any(value["session"][key] != value["assignment"][key] for key in keys):
                raise ProtocolError("inspect session binding mismatch")
    elif kind == "result":
        if fields != {"assignment", "outcome"}:
            raise ProtocolError("invalid result reply")
        _check_snapshot(value["assignment"])
        parse_turn_outcome(json.dumps(value["outcome"]))
    elif fields:
        raise ProtocolError("invalid effect reply")
    return value


def _check_snapshot(value, *, session=False):
    from ..domain.v3 import ASSIGNMENT_STATES

    required = {"assignment_id", "repository_id", "starting_commit", "role", "state"}
    optional = set()
    states = ASSIGNMENT_STATES
    if session:
        required.add("session_id")
        optional.update(("turn_id", "correlation_id"))
        states = {"idle", "running", "waiting", "uncertain"}
    if not isinstance(value, dict) or not required <= value.keys() or value.keys() - required - optional:
        raise ProtocolError("invalid query snapshot")
    identifiers = {"assignment_id": UUID_RE, "correlation_id": UUID_RE, "session_id": UUID_RE,
                   "starting_commit": re.compile(r"(?:[0-9a-f]{40}|[0-9a-f]{64})"),
                   "repository_id": re.compile(r"[A-Za-z0-9_.-]{1,64}"),
                   "role": re.compile(r"[A-Za-z0-9_-]{1,128}"),
                   "turn_id": re.compile(r"[A-Za-z0-9_-]{1,128}")}
    for key, pattern in identifiers.items():
        if key in value and (not isinstance(value[key], str) or not pattern.fullmatch(value[key])):
            raise ProtocolError("invalid snapshot identifier")
    if not isinstance(value["state"], str) or value["state"] not in states:
        raise ProtocolError("invalid snapshot state")
