"""Strict, bounded V2 issue, model-output and comment codecs."""

from dataclasses import asdict
from datetime import datetime
import json
import re

from .protocol import valid_execution_id
from ..domain.sessions import (
    Command, EVIDENCE_CODES, EVENT_STATES, Output, REASON_CODES, SESSION_STATES, Snapshot,
)

MAX_COMMAND_BYTES = 8192
MAX_EVENT_BYTES = 32768
MAX_INSTRUCTION_BYTES = 4096
MAX_EVENT_TEXT_BYTES = 2048
UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}")
REQUIRED = {
    "create": {"session_id"}, "list": set(), "inspect": {"session_id"}, "resume": {"session_id"},
    "send": {"session_id", "instruction"}, "respond": {"session_id", "correlation_id", "instruction"},
    "interrupt": {"session_id", "turn_id"},
}
OPTIONAL = {"create": {"instruction"}, "list": {"after_session_id"}}
# Only synthetic data is permitted. These are additional rejection rules,
# never a guarantee that arbitrary prose is safe to disclose.
PRIVATE = re.compile(
    r"(?i)(?:\b(?:password|passwd|secret|token|api[_ -]?key|authorization|bearer|private key)\b"
    r"|(?:gh[pousr]_|github_pat_|sk-|sk_(?:test|live)_|AKIA|xox[baprs]-)[\w-]+|-----BEGIN "
    r"|\b[A-Z_][A-Z_0-9]*=|\$[A-Z_]|(?:^|[\s\"'=:])(?:/|~/|[a-z]:[\\/]|\\\\)"
    r"|(?<![a-z0-9])(?:/|[a-z]:\\)|\b(?:host(?:name)?|server|user)\s*[:=]|://|\blocalhost\b|\b[\w-]+(?:\.[\w-]+)*\.[a-z]{2,}\b"
    r"|\b(?:\d{1,3}\.){3}\d{1,3}\b|(?:[a-f0-9]{0,4}:){2,}[a-f0-9:]+"
    r"|[\x00-\x08\x0b\x0c\x0e-\x1f\x7f])"
)


class ProtocolError(ValueError):
    def __init__(self, code: str):
        if code not in REASON_CODES:
            raise ValueError("unknown protocol error code")
        self.code = code
        super().__init__(code)


def _pairs(pairs):
    out = {}
    for key, value in pairs:
        if key in out:
            raise ProtocolError("invalid_schema")
        out[key] = value
    return out


def _decode(body: str | bytes, limit: int) -> dict:
    try:
        if isinstance(body, str):
            body = body.encode("utf-8")
        if not isinstance(body, bytes) or len(body) > limit:
            raise ProtocolError("invalid_body")
        value = json.loads(body.decode("utf-8"), object_pairs_hook=_pairs)
    except ProtocolError:
        raise
    except (UnicodeError, ValueError, RecursionError) as exc:
        raise ProtocolError("invalid_body") from exc
    if not isinstance(value, dict):
        raise ProtocolError("invalid_schema")
    return value


def _text(value, limit):
    try:
        return isinstance(value, str) and bool(value.strip()) and len(value.encode()) <= limit
    except UnicodeError:
        return False


def _ids(value):
    for name in ("command_id", "session_id", "correlation_id", "after_session_id", "event_id", "next_cursor"):
        if name in value and not (isinstance(value[name], str) and UUID_RE.fullmatch(value[name])):
            raise ProtocolError("invalid_schema")
    for name in ("turn_id", "thread_id"):
        if name in value and not (isinstance(value[name], str) and valid_execution_id(value[name])):
            raise ProtocolError("invalid_schema")


def parse_command(body: str | bytes) -> Command:
    value = _decode(body, MAX_COMMAND_BYTES)
    version = value.pop("version", None)
    if type(version) is not int:
        raise ProtocolError("invalid_schema")
    if version != 2:
        raise ProtocolError("unsupported_version")
    kind = value.get("kind")
    if not isinstance(kind, str) or kind not in REQUIRED:
        raise ProtocolError("unsupported_kind")
    required = REQUIRED[kind] | {"kind", "command_id"}
    if not required <= value.keys() <= required | OPTIONAL.get(kind, set()):
        raise ProtocolError("invalid_schema")
    _ids(value)
    if "instruction" in value and not _text(value["instruction"], MAX_INSTRUCTION_BYTES):
        raise ProtocolError("invalid_schema")
    return Command(**value)


def _encode(data):
    return json.dumps(data, ensure_ascii=False, separators=(",", ":"), sort_keys=True)


def serialize_command(cmd: Command) -> str:
    body = _encode({"version": 2, **{k: v for k, v in asdict(cmd).items() if v is not None}})
    parse_command(body)
    return body


def _display(text):
    if not _text(text, MAX_EVENT_TEXT_BYTES):
        raise ProtocolError("output_invalid")
    if PRIVATE.search(text):
        raise ProtocolError("disclosure_rejected")


def parse_output(body: str | bytes) -> Output:
    value = _decode(body, MAX_EVENT_BYTES)
    if set(value) != {"disposition", "text"} or value["disposition"] not in ("result", "question", "blocker"):
        raise ProtocolError("output_invalid")
    _display(value["text"])
    return Output(**value)


def _details(data):
    _ids(data)
    codes = data.get("evidence_codes", ())
    if (not isinstance(codes, (tuple, list)) or len(codes) > len(EVIDENCE_CODES)
            or any(not isinstance(c, str) or c not in EVIDENCE_CODES for c in codes)
            or len(codes) != len(set(codes))):
        raise ValueError("invalid evidence")
    for field in ("summary", "question", "blocker"):
        if field in data:
            _display(data[field])
    for state, field in (("awaiting_input", "question"), ("blocked", "blocker")):
        if (data["state"] == state) != (field in data) or (field in data and "correlation_id" not in data):
            raise ValueError("invalid request")


def serialize_event(*, event_id, timestamp, sequence, state, **fields) -> str:
    allowed = {"command_id", "session_id", "thread_id", "turn_id", "correlation_id", "reason_code",
               "evidence_codes", "summary", "question", "blocker", "snapshot", "sessions", "next_cursor"}
    if fields.keys() - allowed or any(v is None for v in fields.values()):
        raise ValueError("invalid event field")
    if not isinstance(timestamp, str) or not re.fullmatch(r"\d{4}-\d\d-\d\dT\d\d:\d\d:\d\dZ", timestamp):
        raise ValueError("invalid timestamp")
    datetime.fromisoformat(timestamp)
    if type(sequence) is not int or sequence < 1 or not isinstance(state, str) or state not in EVENT_STATES:
        raise ValueError("invalid event")
    if state != "rejected" and "command_id" not in fields:
        raise ValueError("missing command")
    if "reason_code" in fields and fields["reason_code"] not in REASON_CODES:
        raise ValueError("invalid reason")
    if state != "completed" and fields.keys() & {"summary", "snapshot", "sessions", "next_cursor"}:
        raise ValueError("unexpected payload")
    if len(fields.keys() & {"summary", "snapshot", "sessions"}) > 1:
        raise ValueError("conflicting payloads")
    if "snapshot" in fields:
        snapshot = fields["snapshot"]
        if not isinstance(snapshot, Snapshot) or snapshot.session_id != fields.get("session_id"):
            raise ValueError("invalid snapshot")
        if snapshot.state not in SESSION_STATES:
            raise ValueError("invalid session state")
        fields["snapshot"] = snapshot.to_dict()
        _details(fields["snapshot"])
    if "sessions" in fields or "next_cursor" in fields:
        page = fields.get("sessions")
        if not isinstance(page, list) or len(page) > 20:
            raise ValueError("invalid page")
        previous = ""
        for row in page:
            if (not isinstance(row, dict) or not {"session_id", "state"} <= row.keys()
                    <= {"session_id", "state", "thread_id", "turn_id"} or row["state"] not in SESSION_STATES):
                raise ValueError("invalid session")
            _ids(row)
            if row["session_id"] <= previous:
                raise ValueError("invalid ordering")
            previous = row["session_id"]
        if "next_cursor" in fields and (len(page) != 20 or fields["next_cursor"] != previous):
            raise ValueError("invalid cursor")
    data = {"version": 2, "producer": "codex-dot-connector-v2", "event_id": event_id,
            "timestamp": timestamp, "sequence": sequence, "state": state, "evidence_codes": [], **fields}
    _details(data)
    body = _encode(data)
    if len(body.encode()) > MAX_EVENT_BYTES:
        raise ValueError("event too large")
    return body
