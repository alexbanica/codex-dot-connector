"""Typed invariants for the durable probe job lifecycle."""

from __future__ import annotations

from dataclasses import dataclass
from enum import StrEnum


class JobState(StrEnum):
    ACCEPTED = "accepted"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    REJECTED = "rejected"
    INDETERMINATE = "indeterminate"

    @property
    def terminal(self) -> bool:
        return self in {self.SUCCEEDED, self.FAILED, self.REJECTED, self.INDETERMINATE}

    def can_transition_to(self, target: "JobState") -> bool:
        return (self == target or
                (self == self.ACCEPTED and target in {self.RUNNING, self.REJECTED}) or
                (self == self.RUNNING and target.terminal and target != self.REJECTED))


@dataclass(frozen=True, slots=True)
class JobIdentity:
    job_id: str
    repository_id: int
    issue_number: int

    def __post_init__(self) -> None:
        if not self.job_id or self.repository_id <= 0 or self.issue_number <= 0:
            raise ValueError("invalid job identity")


@dataclass(frozen=True, slots=True)
class JobClaim:
    identity: JobIdentity
    state: JobState
    reason: str | None
    thread_id: str | None
    turn_id: str | None
    dispatch_intent: bool

    def transition(self, target: JobState) -> "JobClaim":
        if not self.state.can_transition_to(target):
            raise ValueError(f"illegal job transition from {self.state.value} to {target.value}")
        return JobClaim(self.identity, target, self.reason, self.thread_id, self.turn_id, self.dispatch_intent)


@dataclass(frozen=True, slots=True)
class StatusEvent:
    job_id: str | None
    issue_number: int
    state: JobState
    reason_code: str | None = None
    thread_id: str | None = None
    turn_id: str | None = None
    result_code: str | None = None
    evidence_codes: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class IssueCandidate:
    issue_number: int
    job_id: str | None
    rejection_reason: str | None = None


PROBE_MARKER = "CODEX_DOT_PROBE_OK"

EXECUTION_REASON_CODES = frozenset({
    "worker_unavailable", "evidence_unavailable", "marker_mismatch",
    "tool_attempt", "turn_failed", "timeout",
})


@dataclass(frozen=True, slots=True)
class Inspection:
    state: str
    turn_id: str | None = None
    completed: bool = False
    marker_verified: bool = False
    reason: str | None = None

    def terminal_event(self, job: JobClaim) -> StatusEvent | None:
        evidence = ("app_server_completed",) if self.completed else ()
        if job.turn_id:
            evidence += ("turn_id_recorded",)
        if self.state == "succeeded" and self.completed and self.marker_verified and self.turn_id:
            return StatusEvent(
                job.identity.job_id, job.identity.issue_number, JobState.SUCCEEDED,
                thread_id=job.thread_id, turn_id=job.turn_id, result_code=PROBE_MARKER,
                evidence_codes=evidence + ("marker_verified",),
            )
        if self.state == "failed" and self.turn_id:
            return StatusEvent(
                job.identity.job_id, job.identity.issue_number, JobState.FAILED,
                reason_code=self.reason if self.reason in EXECUTION_REASON_CODES else "turn_failed",
                thread_id=job.thread_id, turn_id=job.turn_id, result_code="execution_failed",
                evidence_codes=evidence,
            )
        return None


@dataclass(frozen=True, slots=True)
class PendingEvent:
    event_id: str
    issue_number: int
    body: str
