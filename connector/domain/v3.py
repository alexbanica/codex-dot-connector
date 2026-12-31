"""Immutable identities and command values for repository orchestration."""

from dataclasses import dataclass

COMMAND_KINDS = frozenset({
    "assign", "assignments", "sessions", "inspect", "followup", "respond",
    "interrupt", "result", "approve_spec", "approve_plan",
})
ASSIGNMENT_STATES = frozenset({
    "queued", "running", "waiting", "blocked", "uncertain", "completed",
    "failed", "interrupted",
})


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


@dataclass(frozen=True, slots=True)
class Candidate:
    issue_number: int
    command: Command | None = None
    reason: str | None = None
    author_id: int | None = None
    app_id: int | None = None

    def __post_init__(self):
        if type(self.issue_number) is not int or self.issue_number <= 0:
            raise ValueError("invalid issue number")
        if (self.command is None) == (self.reason is None):
            raise ValueError("candidate needs exactly one decision")
        if self.author_id is not None and (type(self.author_id) is not int or self.author_id <= 0):
            raise ValueError("invalid author identity")
        if self.app_id is not None and (type(self.app_id) is not int or self.app_id <= 0):
            raise ValueError("invalid app identity")
