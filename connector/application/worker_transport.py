"""Application boundary for authenticated worker registration and dispatch."""

import re
from dataclasses import dataclass
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from ..adapters.repositories_v3 import WorkspaceSnapshot


_WORKER_ID = re.compile(r"[A-Za-z0-9_-]{1,128}")


def valid_worker_id(value: object) -> bool:
    """Apply the existing bounded identifier syntax without granting identity."""
    return isinstance(value, str) and _WORKER_ID.fullmatch(value) is not None


@dataclass(frozen=True, slots=True)
class WorkerRegistration:
    worker_id: str
    store_id: str
    incarnation_id: str


class WorkerTransport(Protocol):
    """Transport operations bound to an authenticated, ready registration."""

    def ready_worker(self) -> WorkerRegistration | None: ...

    def transfer_snapshot(self, registration: WorkerRegistration, snapshot: "WorkspaceSnapshot", *, role: str) -> None: ...

    def forward_tool(self, registration: WorkerRegistration, assignment_id: str,
                     operation_id: str, payload: dict) -> dict:
        """Reserve or reconcile the operation and return its verified receipt."""
        ...
