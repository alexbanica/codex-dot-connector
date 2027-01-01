"""Immutable identities and command values for repository orchestration."""

from dataclasses import dataclass
from datetime import datetime

COMMAND_KINDS = frozenset({
    "assign", "assignments", "sessions", "inspect", "followup", "respond",
    "interrupt", "result",
})
ASSIGNMENT_STATES = frozenset({
    "queued", "running", "waiting", "blocked", "uncertain", "completed",
    "failed", "interrupted",
})


def issue_creation_time(value: str) -> datetime:
    """Parse the canonical whole-second UTC timestamp from GitHub issue evidence."""
    if not isinstance(value, str) or len(value) != 20:
        raise ValueError("invalid issue creation time")
    stamp = datetime.fromisoformat(value)
    if stamp.isoformat(timespec="seconds").replace("+00:00", "Z") != value or not value.endswith("Z"):
        raise ValueError("invalid issue creation time")
    return stamp


@dataclass(frozen=True, slots=True)
class Command:
    kind: str
    command_id: str
    assignment_id: str | None = None
    role: str | None = None
    repository_id: str | None = None
    revision: str | None = None
    session_id: str | None = None
    turn_id: str | None = None
    correlation_id: str | None = None
    instruction: str | None = None
    artifact_digest: str | None = None
    spec_digest: str | None = None
    grant_revision: str | None = None
    cursor: str | None = None


@dataclass(frozen=True, slots=True)
class Candidate:
    issue_number: int
    command: Command | None = None
    reason: str | None = None
    author_id: int | None = None
    app_id: int | None = None
    issue_node_id: str | None = None
    issue_created_at: str | None = None

    def __post_init__(self):
        if type(self.issue_number) is not int or self.issue_number <= 0:
            raise ValueError("invalid issue number")
        if (self.command is None) == (self.reason is None):
            raise ValueError("candidate needs exactly one decision")
        if self.author_id is not None and (type(self.author_id) is not int or self.author_id <= 0):
            raise ValueError("invalid author identity")
        if self.app_id is not None and (type(self.app_id) is not int or self.app_id <= 0):
            raise ValueError("invalid app identity")

        if (self.issue_node_id is None) != (self.issue_created_at is None):
            raise ValueError("incomplete issue creation evidence")
        if self.issue_node_id is not None:
            if not isinstance(self.issue_node_id, str) or not 1 <= len(self.issue_node_id) <= 256:
                raise ValueError("invalid issue node identity")
            issue_creation_time(self.issue_created_at)
