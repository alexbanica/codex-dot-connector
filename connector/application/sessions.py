"""Single-owner V2 command admission, durable effects and turn recovery."""

from dataclasses import replace
import time
from uuid import uuid4

from ..domain.sessions import Candidate, Command, Snapshot, TurnObservation, Work
from .ports import DispatchRefused, SessionLedger, SessionQueuePort, SessionWorker, WorkerUnavailable


def _identity(snapshot: Snapshot) -> dict:
    return {key: value for key, value in (("thread_id", snapshot.thread_id), ("turn_id", snapshot.turn_id))
            if value is not None}


def _rejection(cmd: Command, snap: Snapshot | None, busy: bool) -> str | None:
    if cmd.kind == "list":
        return None
    if cmd.kind == "create":
        return "busy" if busy else ("session_exists" if snap else None)
    if snap is None:
        return "session_not_found"
    if cmd.kind == "inspect":
        return None
    if snap.state == "indeterminate":
        return "session_indeterminate"
    if cmd.kind == "interrupt":
        if cmd.turn_id != snap.turn_id or not snap.thread_id:
            return "invalid_turn_id"
        return None if snap.state == "running" else "interrupt_too_late"
    if busy:
        return "busy"
    if cmd.kind == "respond" and cmd.correlation_id != snap.correlation_id:
        return "stale_correlation_id"
    if cmd.kind == "send" and snap.correlation_id:
        return "outstanding_request"
    return None


class SessionLifecycle:
    def __init__(self, ledger: SessionLedger, queue: SessionQueuePort, worker: SessionWorker,
                 config, stop_event, clock=time.time):
        self.ledger = ledger
        self.queue = queue
        self.worker = worker
        self.config = config
        self.stop_event = stop_event
        self.clock = clock

    def busy(self) -> bool:
        return bool(self.ledger.unfinished() or self.ledger.v1_risks())

    def poll(self, *, busy: bool, ready: bool) -> None:
        for candidate in self.queue.candidates(self.ledger.seen):
            if self.stop_event.is_set():
                break
            self.admit(candidate, busy=busy, ready=ready)

    def admit(self, candidate: Candidate, busy: bool = False, ready: bool = True) -> None:
        db, number, cmd = self.ledger, candidate.issue_number, candidate.command
        with db.transaction():
            if not db.claim(candidate):
                return
            snap = db.snapshot(cmd.session_id) if cmd.session_id else None
            occupied = busy or bool(db.v1_risks()) or any(w.issue_number != number for w in db.unfinished())
            reason = _rejection(cmd, snap, occupied)
            if not reason and not ready and cmd.kind not in ("interrupt", "list", "inspect"):
                reason = "worker_unavailable"
            if reason:
                self._end(number, "rejected", reason_code=reason)
                return
            db.emit(number, "accepted", **(_identity(snap) if cmd.kind == "interrupt" else {}))
            if cmd.kind == "list":
                rows, cursor = db.page(cmd.after_session_id)
                self._end(number, "completed", sessions=rows, **({"next_cursor": cursor} if cursor else {}))
                return
            if cmd.kind == "inspect":
                self._end(number, "completed", snapshot=snap, **_identity(snap))
                return
            if cmd.kind == "create":
                db.save(Snapshot(cmd.session_id, "idle", command_id=cmd.command_id))
            elif cmd.kind == "respond":
                db.save(snap, (cmd.command_id, cmd.correlation_id))
            elif cmd.kind == "interrupt":
                db.update(number, phase="interrupting", turn_id=cmd.turn_id, since=self.clock())
        if cmd.kind == "interrupt":
            # Never repeat this request, even on a lost acknowledgement.
            try:
                self.worker.v2_interrupt(snap.thread_id, cmd.turn_id)
            except WorkerUnavailable:
                pass
        elif not self.stop_event.is_set():
            self._execute(db.work(number))

    def _end(self, number, state, **fields):
        self.ledger.update(number, phase="done")
        self.ledger.emit(number, state, **fields)

    def _execute(self, work: Work):
        db, cmd, number = self.ledger, work.command, work.issue_number
        snap = db.snapshot(cmd.session_id)
        if cmd.kind == "create" and work.phase == "accepted":
            with db.transaction():
                db.update(number, phase="creating")
            try:
                thread = self.worker.v2_create()
            except WorkerUnavailable:
                self._lost_creation(work)
                return
            snap = replace(snap, thread_id=thread, evidence_codes=("thread_id_recorded",))
            with db.transaction():
                db.save(snap)
                db.update(number, phase="bound")
        if self.stop_event.is_set():
            return
        if cmd.kind == "respond" and db.reservation(cmd.session_id) != (cmd.command_id, cmd.correlation_id):
            raise ValueError("unverified response reservation")
        try:
            boundary = self.worker.v2_resume(snap.thread_id)
            if boundary != snap.turn_id:
                raise WorkerUnavailable("thread boundary mismatch")
        except WorkerUnavailable:
            with db.transaction():
                db.save(snap)
                self._end(number, "failed", reason_code="thread_unavailable", **_identity(snap))
            return
        if cmd.instruction is None:
            with db.transaction():
                self._end(number, "completed", evidence_codes=("thread_id_recorded",), **_identity(snap))
            return
        if self.stop_event.is_set():
            return
        # The old request is consumed with the intent. Only a definitive
        # refusal in this process can roll it back to the original snapshot.
        running = Snapshot(cmd.session_id, "running", snap.thread_id, command_id=cmd.command_id,
                           summary=snap.summary, evidence_codes=("thread_id_recorded",))
        with db.transaction():
            db.update(number, phase="dispatching", boundary=boundary, since=self.clock())
            db.save(running)
        try:
            turn = self.worker.v2_start(snap.thread_id, boundary, cmd.instruction)
        except DispatchRefused:
            with db.transaction():
                db.save(snap)
                self._end(number, "failed", reason_code="worker_unavailable", **_identity(snap))
            return
        except WorkerUnavailable:
            return
        with db.transaction():
            self._acknowledge(number, running, turn)

    def _acknowledge(self, number: int, snap: Snapshot, turn: str) -> Snapshot:
        codes = ("thread_id_recorded", "turn_id_recorded")
        snap = replace(snap, turn_id=turn, evidence_codes=codes)
        now = self.clock()
        self.ledger.update(number, phase="running", turn_id=turn, since=now, progress_at=now)
        self.ledger.save(snap)
        self.ledger.emit(number, "running", evidence_codes=codes, **_identity(snap))
        return snap

    def _lost_creation(self, work: Work):
        with self.ledger.transaction():
            snap = self.ledger.snapshot(work.command.session_id)
            self.ledger.save(replace(snap, state="indeterminate"))
            self._end(work.issue_number, "indeterminate", reason_code="thread_unavailable")

    def resume_pending(self):
        for work in self.ledger.unfinished():
            if work.phase in ("accepted", "bound") and not self.stop_event.is_set():
                self._execute(work)

    def recover(self, *, allow_effects=True):
        """One bounded observation per active turn, without waiting for completion."""
        for work in self.ledger.unfinished():
            if work.phase in ("accepted", "bound"):
                if allow_effects and not self.stop_event.is_set():
                    self._execute(work)
            elif work.phase == "creating":
                self._lost_creation(work)
            elif work.phase in ("dispatching", "running", "risk"):
                self._observe(work)
        for job in self.ledger.v1_risks():
            try:
                observed = self.worker.inspect(job.thread_id, job.turn_id, self.config.request_timeout)
                if observed.terminal_event(job) or (observed.state != "running" and self.worker.v2_quiescent() is True):
                    self.ledger.clear_v1_risk(job.identity.job_id)
            except WorkerUnavailable:
                continue

    def _observe(self, work: Work):
        db, number = self.ledger, work.issue_number
        snap = db.snapshot(work.command.session_id)
        try:
            observed = self.worker.v2_inspect(snap.thread_id, work.boundary, work.turn_id)
        except WorkerUnavailable:
            observed = None
        now = self.clock()
        if work.phase == "risk":
            try:
                ended = observed is not None and observed.state != "running"
                if ended or (observed is None and self.worker.v2_quiescent() is True):
                    with db.transaction():
                        db.update(number, phase="done")
            except WorkerUnavailable:
                pass
            return
        with db.transaction():
            if observed is None:
                if now - work.since >= self.config.reconcile_seconds:
                    db.save(replace(snap, state="indeterminate"))
                    db.update(number, phase="risk")
                    db.emit(number, "indeterminate", reason_code="evidence_unavailable", **_identity(snap))
                    self._finish_interrupts(snap, "indeterminate")
                return
            if work.turn_id is None:
                snap = self._acknowledge(number, snap, observed.turn_id)
                work = db.work(number)
            if observed.state == "running":
                db.update(number, since=now)
                if now - work.progress_at >= 15:
                    db.emit(number, "progress", evidence_codes=("turn_running",), **_identity(snap))
                    db.update(number, progress_at=now)
                return
            self._finish_turn(work, snap, observed)

    def _finish_turn(self, work: Work, snap: Snapshot, observed: TurnObservation):
        fields = {}
        state = observed.state
        evidence = ["thread_id_recorded", "turn_id_recorded"]
        if state == "completed":
            output = observed.output
            evidence.append("turn_completed")
            if self.ledger.echoes_instruction(snap.session_id, output.text):
                state = "failed"
                fields["reason_code"] = "disclosure_rejected"
            else:
                evidence.append("result_schema_validated")
                if output.disposition == "result":
                    fields["summary"] = output.text
                    snap = replace(snap, summary=output.text)
                else:
                    state = "awaiting_input" if output.disposition == "question" else "blocked"
                    fields = {output.disposition: output.text, "correlation_id": str(uuid4())}
                    snap = replace(snap, **fields)
        elif state == "interrupted":
            evidence.append("turn_interrupted")
        else:
            fields["reason_code"] = observed.reason or "turn_failed"
            evidence.append("turn_completed" if observed.reason in
                            ("output_invalid", "disclosure_rejected", "tool_attempt") else "turn_failed")
        snap = replace(snap, state=state, evidence_codes=tuple(evidence))
        self.ledger.save(snap)
        self._end(work.issue_number, state, evidence_codes=evidence, **_identity(snap), **fields)
        self._finish_interrupts(snap, state)

    def _finish_interrupts(self, snap: Snapshot, state: str):
        for other in self.ledger.unfinished():
            if (other.phase != "interrupting" or other.command.session_id != snap.session_id
                    or other.turn_id != snap.turn_id):
                continue
            if state == "interrupted":
                self._end(other.issue_number, state, evidence_codes=("turn_interrupted",), **_identity(snap))
            elif state == "indeterminate":
                self._end(other.issue_number, state, reason_code="evidence_unavailable", **_identity(snap))
            else:
                self._end(other.issue_number, "failed", reason_code="interrupt_too_late", **_identity(snap))

    def deliver_outbox(self):
        inaccessible = set()
        for event in self.ledger.pending_events():
            if self.stop_event.is_set():
                return
            if event.issue_number in inaccessible:
                continue
            if self.queue.deliver(event.issue_number, event.body):
                self.ledger.mark_delivered(event.event_id)
            else:
                inaccessible.add(event.issue_number)
