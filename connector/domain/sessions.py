"""Immutable V2 command, conversation and snapshot values."""

from dataclasses import dataclass, fields


SESSION_STATES = frozenset({
    "idle", "running", "awaiting_input", "blocked", "completed",
    "failed", "interrupted", "indeterminate",
})
EVENT_STATES = (SESSION_STATES - {"idle"}) | {"accepted", "progress", "rejected"}
REASON_CODES = frozenset({
    "invalid_body", "invalid_schema", "unsupported_version", "unsupported_kind",
    "unauthorized_author", "unauthorized_app", "pull_request", "issue_not_open",
    "edited_issue", "duplicate_command_id", "session_not_found", "session_exists",
    "busy", "outstanding_request", "stale_correlation_id", "invalid_turn_id",
    "thread_unavailable", "turn_failed", "turn_indeterminate", "interrupt_too_late",
    "worker_unavailable", "evidence_unavailable", "output_invalid", "disclosure_rejected",
    "tool_attempt", "session_indeterminate",
})
EVIDENCE_CODES = frozenset({
    "thread_id_recorded", "turn_id_recorded", "turn_completed", "result_schema_validated",
    "turn_interrupted", "turn_running", "turn_failed", "history_reconciled",
})


@dataclass(frozen=True, slots=True)
class Command:
    kind: str
    command_id: str
    session_id: str | None = None
    instruction: str | None = None
    correlation_id: str | None = None
    turn_id: str | None = None
    after_session_id: str | None = None


@dataclass(frozen=True, slots=True)
class Candidate:
    issue_number: int
    command: Command | None = None
    reason: str | None = None

    def __post_init__(self):
        if type(self.issue_number) is not int or self.issue_number <= 0:
            raise ValueError("invalid issue number")
        if (self.command is None) == (self.reason is None):
            raise ValueError("expected one admission decision")
        if self.reason is not None and self.reason not in REASON_CODES:
            raise ValueError("invalid issue rejection")


@dataclass(frozen=True, slots=True)
class Output:
    disposition: str
    text: str


@dataclass(frozen=True, slots=True)
class TurnObservation:
    state: str
    turn_id: str
    output: Output | None = None
    reason: str | None = None


@dataclass(frozen=True, slots=True)
class Snapshot:
    session_id: str
    state: str
    thread_id: str | None = None
    turn_id: str | None = None
    command_id: str | None = None
    summary: str | None = None
    correlation_id: str | None = None
    question: str | None = None
    blocker: str | None = None
    evidence_codes: tuple[str, ...] = ()

    def to_dict(self) -> dict:
        return {f.name: getattr(self, f.name) for f in fields(self) if getattr(self, f.name) is not None}


@dataclass(frozen=True, slots=True)
class Work:
    issue_number: int
    command: Command
    phase: str = "accepted"
    boundary: str | None = None
    turn_id: str | None = None
    since: float = 0.0
    progress_at: float = 0.0
