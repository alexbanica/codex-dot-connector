"""Coordinate claims, dispatch, recovery, and delivery of durable status events."""

from __future__ import annotations

import threading
import time
import uuid
from dataclasses import replace
from typing import TYPE_CHECKING
from ..domain.lifecycle import Inspection, JobClaim, JobIdentity, JobState, StatusEvent
from .ports import Ledger, Queue, StatusEncoder, WorkerPort, WorkerUnavailable

if TYPE_CHECKING:
    from ..config import ControllerConfig
    from .sessions import SessionLifecycle


class ProbeLifecycle:
    def __init__(
        self, ledger: Ledger, queue: Queue, worker: WorkerPort, encode_status: StatusEncoder,
        config: ControllerConfig, stop_event: threading.Event, sessions: SessionLifecycle | None = None,
    ) -> None:
        self.ledger = ledger
        self.queue = queue
        self.worker = worker
        self.encode_status = encode_status
        self.config = config
        self.stop_event = stop_event
        self.sessions = sessions
        self._windows = {}
        self._probe_first = False

    def poll_and_report(self, *, allow_execution: bool = True) -> None:
        self.queue.verify_reporter()
        ready = self.worker.ready()
        if self.sessions:
            self._poll_both(ready, allow_execution=allow_execution)
            return
        self.queue.heartbeat(ready, bool(self.ledger.jobs_needing_reconciliation()))
        self.reconcile(ready=ready and allow_execution)
        if not self.stop_event.is_set():
            self.poll(ready=allow_execution and self.worker.ready())
        if not self.stop_event.is_set():
            self.deliver_outbox()

    def _poll_both(self, ready: bool, *, allow_execution: bool = True) -> None:
        sessions = self.sessions
        probes = self.ledger.jobs_needing_reconciliation()
        self.queue.heartbeat(ready, bool(probes) or sessions.busy() or not allow_execution)
        if allow_execution and ready and not probes:
            sessions.resume_pending()
        if allow_execution and ready and not sessions.busy() and not any(job.dispatch_intent for job in probes):
            self.reconcile(ready=ready)
        if self.stop_event.is_set():
            return

        # Rotate first use of the idle slot. Both queues are also serviced
        # while occupied, including sticky V2 busy decisions and read-only work.
        def poll_probes():
            self.poll(ready=allow_execution and not sessions.busy() and self.worker.ready())

        def poll_sessions():
            sessions.poll(busy=not allow_execution or bool(self.ledger.jobs_needing_reconciliation()), ready=ready)

        polls = (poll_probes, poll_sessions) if self._probe_first else (poll_sessions, poll_probes)
        if not probes and not sessions.busy():
            self._probe_first = not self._probe_first
        for poll in polls:
            if not self.stop_event.is_set():
                poll()
        if not self.stop_event.is_set():
            # A V1 issue-local transport failure must not starve sessions.
            # V2 rechecks both repository and reporter before writing.
            try:
                self.deliver_outbox()
            finally:
                sessions.deliver_outbox()

    def poll(self, *, ready: bool) -> None:
        if self.stop_event.is_set():
            return
        repository_id = self.config.repository_id
        for candidate in self.queue.candidates():
            if self.stop_event.is_set():
                return
            number = candidate.issue_number
            if self.sessions and self.sessions.ledger.seen(number):
                continue
            if self.ledger.get_issue_job(repository_id, number) is not None:
                continue
            if candidate.rejection_reason is not None:
                self.reject(number, candidate.job_id, candidate.rejection_reason)
                continue
            job_id = candidate.job_id
            if job_id is None:
                continue
            if self.ledger.get_job(job_id) is not None:
                self.reject(number, job_id, "duplicate_job_id")
                continue
            if not ready or self.ledger.jobs_needing_reconciliation():
                continue
            identity = JobIdentity(job_id, repository_id, number)
            event = StatusEvent(job_id, number, JobState.ACCEPTED)
            if self.claim(identity, event):
                break

    def reject(self, number: int, job_id: str | None, reason: str) -> None:
        repository_id = self.config.repository_id
        key = "rejected-" + str(uuid.uuid5(uuid.NAMESPACE_URL, f"{repository_id}/{number}"))
        identity = JobIdentity(key, repository_id, number)
        self.claim(identity, StatusEvent(
            job_id, number, JobState.REJECTED, reason_code=reason, result_code="request_rejected",
        ))

    def claim(self, identity: JobIdentity, event: StatusEvent) -> bool:
        with self.ledger.transaction():
            inserted = self.ledger.insert_job(
                identity.job_id, identity.repository_id, identity.issue_number,
                event.state.value, event.reason_code,
            )
            if inserted:
                self.queue_event(identity.job_id, event)
        return inserted

    def reconcile(self, *, ready: bool) -> None:
        for job in self.ledger.jobs_needing_reconciliation():
            if not job.dispatch_intent and (not ready or self.stop_event.is_set()):
                continue
            try:
                self.run_or_reconcile(job)
            except WorkerUnavailable:
                # A pre-dispatch failure leaves the claim eligible for another poll.
                continue

    def run_or_reconcile(self, job: JobClaim) -> None:
        if job.dispatch_intent:
            self.reconcile_dispatched(job)
            return
        if self.stop_event.is_set():
            return

        # A saved unused thread may be replaced because dispatch intent is durably false.
        key = job.identity.job_id
        thread_id = self.worker.create_thread()
        with self.ledger.transaction():
            self.ledger.set_thread(key, thread_id)
        if self.stop_event.is_set():
            return
        started = job.transition(JobState.RUNNING)
        with self.ledger.transaction():
            self.ledger.set_state(key, started.state.value)
            self.ledger.begin_dispatch(key)
            self.queue_event(key, StatusEvent(key, job.identity.issue_number, started.state, thread_id=thread_id))
        if self.stop_event.is_set():
            return

        try:
            turn_id = self.worker.dispatch(thread_id)
            with self.ledger.transaction():
                self.ledger.set_turn(key, turn_id)
        except (WorkerUnavailable, OSError, ValueError):
            # A dispatch acknowledgement may have been lost. The stored intent forbids replay.
            pass
        current = self.ledger.get_job(key)
        if current is not None:
            self.reconcile_dispatched(current)

    def reconcile_dispatched(self, job: JobClaim) -> None:
        key = job.identity.job_id
        number = job.identity.issue_number
        if not job.thread_id:
            self.finish(StatusEvent(
                key, number, JobState.INDETERMINATE, reason_code="evidence_unavailable", turn_id=job.turn_id,
            ))
            return
        deadline = time.monotonic() + self.config.reconcile_seconds
        shutdown_deadline = None
        observed_running = False
        if self.sessions:
            deadline, observed_running = self._windows.get(key, (deadline, False))
        while True:
            now = time.monotonic()
            if self.stop_event.is_set() and shutdown_deadline is None:
                shutdown_deadline = now + self.config.shutdown_seconds
            if shutdown_deadline is not None and now >= shutdown_deadline:
                return
            remaining = min(deadline, shutdown_deadline if shutdown_deadline is not None else deadline) - now
            try:
                inspection = self.worker.inspect(job.thread_id, job.turn_id, max(0.1, remaining))
            except WorkerUnavailable:
                inspection = Inspection("ambiguous")
            if inspection.turn_id is not None and job.turn_id is None:
                with self.ledger.transaction():
                    self.ledger.set_turn(key, inspection.turn_id)
                job = replace(job, turn_id=inspection.turn_id)
            event = inspection.terminal_event(job)
            if event is not None:
                self.finish(event)
                return
            observed_running |= inspection.state == "running"
            if time.monotonic() >= deadline or (inspection.state in {"absent", "ambiguous"} and not observed_running):
                if self.stop_event.is_set():
                    return
                self.finish(StatusEvent(
                    key, number, JobState.INDETERMINATE, reason_code="evidence_unavailable",
                    thread_id=job.thread_id, turn_id=job.turn_id, result_code="execution_indeterminate",
                    evidence_codes=("turn_id_recorded",) if job.turn_id else (),
                ))
                return
            if self.sessions:
                # Leave the remaining reconciliation window open across ticks.
                # A long V1 probe must not block V2 inspect/list or reporting.
                self._windows[key] = (deadline, observed_running)
                return
            delay = min(1, max(0, deadline - time.monotonic()))
            if self.stop_event.is_set():
                time.sleep(delay)
            else:
                self.stop_event.wait(delay)

    def finish(self, event: StatusEvent) -> None:
        key = event.job_id
        if key is None:
            raise ValueError("execution result has no job identity")
        self._windows.pop(key, None)
        current = self.ledger.get_job(key)
        if current is None or current.state.terminal:
            return
        finished = current.transition(event.state)
        with self.ledger.transaction():
            self.ledger.set_state(
                key, finished.state.value, reason=event.reason_code, result_code=event.result_code,
                evidence_code=",".join(event.evidence_codes) if event.evidence_codes else None,
            )
            self.queue_event(key, event)

    def queue_event(self, key: str, event: StatusEvent) -> None:
        event_id = str(uuid.uuid4())
        self.ledger.enqueue(event_id, key, event.issue_number, self.encode_status(event, event_id))

    def deliver_outbox(self) -> None:
        inaccessible = set()
        for event in self.ledger.pending_events():
            if event.issue_number in inaccessible:
                continue
            if self.queue.deliver(event.issue_number, event.body):
                self.ledger.mark_delivered(event.event_id)
            else:
                inaccessible.add(event.issue_number)
