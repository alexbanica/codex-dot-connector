"""Strict assignment-bound V3 IPC envelope."""

import json
import re

MAX_REQUEST_BYTES = 24576
_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")
_OPS = {"thread_start", "turn_start", "turn_inspect", "turn_interrupt"}


class V3IPCError(ValueError):
    """The local worker request is malformed or outside the V3 interface."""


def parse_request(body, assignment_id, workspace_id):
    if (not isinstance(assignment_id, str) or not _ID.fullmatch(assignment_id)
            or not isinstance(workspace_id, str) or not _ID.fullmatch(workspace_id)):
        raise V3IPCError("invalid binding")
    try:
        raw = body.encode("utf-8") if isinstance(body, str) else body
        if not isinstance(raw, bytes) or len(raw) > MAX_REQUEST_BYTES:
            raise V3IPCError("request limit")
        data = json.loads(raw)
    except (UnicodeError, ValueError, RecursionError):
        raise V3IPCError("invalid request") from None
    if not isinstance(data, dict) or set(data) != {
        "version", "assignment_id", "workspace_id", "operation", "payload",
    }:
        raise V3IPCError("invalid fields")
    if (type(data["version"]) is not int or data["version"] != 3
            or data["assignment_id"] != assignment_id
            or data["workspace_id"] != workspace_id
            or not isinstance(data["operation"], str) or data["operation"] not in _OPS
            or not isinstance(data["payload"], dict)):
        raise V3IPCError("binding mismatch")
    return data
