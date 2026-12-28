"""Conversions from durable SQLite records into lifecycle domain objects."""

from collections.abc import Mapping

from ..domain.lifecycle import JobClaim, JobIdentity, JobState


def claimed_job(record: Mapping[str, object]) -> JobClaim:
    return JobClaim(
        JobIdentity(str(record["job_id"]), int(record["repository_id"]), int(record["issue_number"])),
        JobState(str(record["state"])),
        _optional_string(record["reason"]),
        _optional_string(record["thread_id"]),
        _optional_string(record["turn_id"]),
        bool(record["dispatch_intent"]),
    )


def _optional_string(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str):
        raise ValueError("invalid job record")
    return value
