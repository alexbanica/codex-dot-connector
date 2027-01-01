"""Approval state transitions for controller-owned assignments."""

from dataclasses import dataclass, replace
from enum import StrEnum
from hashlib import sha256


class DecisionRejected(ValueError):
    """The command does not match the current authoritative state."""


@dataclass(frozen=True, slots=True)
class ApprovalRequest:
    assignment_id: str
    grant_revision: str
    correlation_id: str
    artifact_digest: str
    spec_digest: str | None = None


@dataclass(frozen=True, slots=True)
class ApprovalGates:
    assignment_id: str
    grant_revision: str
    spec_digest: str | None = None
    plan_digest: str | None = None
    approved_spec: str | None = None
    approved_plan: str | None = None
    request: ApprovalRequest | None = None
    launch_reserved: bool = False

    def observe(self, spec_digest: str, plan_digest: str | None = None):
        """Apply verified artifact digests and invalidate approvals for changed inputs."""
        if spec_digest != self.spec_digest:
            return replace(
                self, spec_digest=spec_digest, plan_digest=plan_digest,
                approved_spec=None, approved_plan=None, request=None,
            )
        if plan_digest != self.plan_digest:
            pending = self.request if self.request and self.request.spec_digest is None else None
            return replace(self, plan_digest=plan_digest, approved_plan=None, request=pending)
        return self

    def request_spec(self, correlation_id: str):
        if self.request or not self.spec_digest or self.spec_digest == self.approved_spec:
            raise DecisionRejected("spec_request_unavailable")
        return replace(self, request=ApprovalRequest(
            self.assignment_id, self.grant_revision, correlation_id, self.spec_digest,
        ))

    def request_plan(self, correlation_id: str, *, readiness_digest: str):
        if (self.request or not self.plan_digest or self.plan_digest != readiness_digest
                or self.plan_digest == self.approved_plan or not self.approved_spec
                or self.approved_spec != self.spec_digest):
            raise DecisionRejected("plan_request_unavailable")
        return replace(self, request=ApprovalRequest(
            self.assignment_id, self.grant_revision, correlation_id,
            self.plan_digest, self.approved_spec,
        ))

    def approve(self, response: ApprovalRequest, *, author_id: int,
                authorized_approver_id: int, current_grant_revision: str):
        if (self.request is None or type(author_id) is not int
                or author_id != authorized_approver_id
                or current_grant_revision != self.grant_revision or response != self.request):
            raise DecisionRejected("approval_correlation_mismatch")
        if response.spec_digest is None:
            return replace(self, approved_spec=response.artifact_digest, request=None)
        return replace(self, approved_plan=response.artifact_digest, request=None)

    def reserve_launch(self, *, current_grant_revision: str):
        """Return state that must be persisted before the worker creates a thread."""
        if (self.launch_reserved or current_grant_revision != self.grant_revision
                or not self.approved_plan or self.approved_plan != self.plan_digest
                or not self.approved_spec or self.approved_spec != self.spec_digest):
            raise DecisionRejected("implementation_launch_unavailable")
        return replace(self, launch_reserved=True)


class DependencyState(StrEnum):
    READY = "ready"
    WAITING = "waiting"
    BLOCKED = "blocked"


@dataclass(frozen=True, slots=True)
class Dependency:
    grant_id: str
    grant_revision: str
    dependencies: tuple[str, ...]
    state: str
    handoff_verified: bool = False
    integration_required: bool = False


def dependency_state(assignment_id: str, assignments: dict[str, Dependency]) -> DependencyState:
    """Check transitive authority and cycles before treating a handoff as ready."""
    root = assignments[assignment_id]
    visiting = set()
    checked = {}

    def visit(identifier):
        if identifier in visiting:
            raise DecisionRejected("dependency_cycle")
        if identifier in checked:
            return checked[identifier]
        item = assignments.get(identifier)
        if item is None:
            raise DecisionRejected("dependency_missing")
        if (item.grant_id, item.grant_revision) != (root.grant_id, root.grant_revision):
            raise DecisionRejected("dependency_grant_mismatch")
        visiting.add(identifier)
        prerequisites = [visit(dependency_id) for dependency_id in item.dependencies]
        visiting.remove(identifier)
        if item.state in {"blocked", "failed", "uncertain", "interrupted"} or (
            DependencyState.BLOCKED in prerequisites
            or item.state == "completed" and not item.handoff_verified
            or item.integration_required
        ):
            state = DependencyState.BLOCKED
        elif DependencyState.WAITING in prerequisites or item.state != "completed":
            state = DependencyState.WAITING
        else:
            state = DependencyState.READY
        checked[identifier] = state
        return state

    visiting.add(assignment_id)
    states = [visit(dependency_id) for dependency_id in root.dependencies]
    if DependencyState.BLOCKED in states:
        return DependencyState.BLOCKED
    if DependencyState.WAITING in states:
        return DependencyState.WAITING
    return DependencyState.READY


@dataclass(frozen=True, slots=True)
class Capacity:
    executing_limit: int = 1
    live_session_limit: int = 8
    queue_limit: int = 16

    def __post_init__(self):
        if not (type(self.executing_limit) is int and type(self.live_session_limit) is int
                and type(self.queue_limit) is int and 1 <= self.executing_limit <= self.live_session_limit
                and 1 <= self.queue_limit):
            raise ValueError("invalid_capacity_limits")

    def can_dispatch(self, role: str, executing_roles: tuple[str, ...],
                     *, legacy_busy: bool, role_limit: int) -> bool:
        return (not legacy_busy and len(executing_roles) < self.executing_limit
                and executing_roles.count(role) < role_limit)

    def can_create_session(self, live_sessions: int) -> bool:
        return live_sessions < self.live_session_limit

    def can_admit(self, queued: int) -> bool:
        return queued < self.queue_limit


def execute_effect(ledger, assignment_id, intent, dispatch, authorize, observe):
    """Run one authorized effect with an intent that survives a lost acknowledgment.

    The caller supplies a unique intent ID for each admitted command and effect.
    Dispatch and observation adapters must use the identifiers bound to the intent.
    The observer returns an assignment state only for independently verified evidence.
    An unresolved dispatch keeps its intent for recovery.
    """
    with ledger.transaction():
        if not authorize() or not ledger.reserve_intent(assignment_id, intent):
            raise DecisionRejected("effect_not_authorized_or_already_reserved")
    if not authorize():
        with ledger.transaction():
            ledger.reconcile_intent(assignment_id, expected_intent=intent,
                                    observed_state="blocked", clear_intent=True)
        return "blocked"
    try:
        acknowledgement = dispatch()
        state = observe(acknowledgement)
    except OSError:
        state = None
    with ledger.transaction():
        ledger.reconcile_intent(
            assignment_id, expected_intent=intent, observed_state=state or "uncertain",
            clear_intent=state not in (None, "uncertain"),
        )
    return state or "uncertain"


def match_assignment_grant(candidate, config):
    """Match verified queue provenance and exact assignment scope against operator policy."""
    command = candidate.command
    if command is None or command.kind != "assign" or not config.enabled:
        raise DecisionRejected("assignment_admission_unavailable")
    grant = config.grant_map.get(command.command_id)
    registration = config.repository_map.get(command.repository_id)
    instruction_digest = sha256((command.instruction or "").encode("utf-8")).hexdigest()
    if (grant is None or registration is None
            or candidate.author_id not in config.operator_user_ids
            or candidate.app_id not in config.operator_app_ids
            or grant.authorized_user_id != candidate.author_id
            or grant.authorized_app_id != candidate.app_id
            or grant.repository_id != command.repository_id
            or grant.starting_commit != command.revision
            or command.revision not in registration.allowed_revisions
            or command.role not in grant.permitted_roles
            or grant.instruction_sha256 != instruction_digest
            or "read" not in grant.actions):
        raise DecisionRejected("assignment_grant_mismatch")
    return grant


def match_current_access(original, requester, config, *, recorded_grant_revision):
    """Revalidate the original assignment and require its owning principal."""
    grant = match_assignment_grant(original, config)
    if (str(grant.grant_revision) != recorded_grant_revision
            or requester.author_id != original.author_id
            or requester.app_id != original.app_id):
        raise DecisionRejected("assignment_unavailable")
    return grant


def admit_assignment(ledger, candidate, config, queued_count):
    """Persist the authorized command and initial assignment in one transaction."""
    grant = match_assignment_grant(candidate, config)
    command = candidate.command
    revision = str(grant.grant_revision)
    with ledger.transaction():
        if queued_count() >= config.max_queue_size:
            raise DecisionRejected("assignment_queue_full")
        if ledger.open_assignment_count() >= config.max_assignments:
            raise DecisionRejected("assignment_capacity_full")
        if not ledger.claim(candidate, grant_id=grant.assignment_id, grant_revision=revision):
            return False
        ledger.assignment(
            assignment_id=command.command_id, issue_number=candidate.issue_number,
            grant_id=grant.assignment_id, grant_revision=revision,
            repository_id=grant.repository_id, starting_commit=grant.starting_commit,
            role=command.role,
        )
        ledger.bind_assignment_scope(command.command_id, config.repository_map[grant.repository_id])
    return True


class AssignmentQueries:
    """Answer authorized reads from durable state with bounded opaque pages."""

    _PAGE_SIZE = 20
    _MAX_CURSORS = 128

    def __init__(self, ledger, current_config):
        self.ledger = ledger
        self.current_config = current_config
        self.bound_repositories = current_config().repository_map
        self._cursors = {}

    def _authorize(self, assignment, candidate):
        if assignment is None:
            raise DecisionRejected("assignment_unavailable")
        original = self.ledger.assignment_origin(assignment["assignment_id"])
        if original is None:
            raise DecisionRejected("assignment_unavailable")
        current = self.current_config()
        repository_id = assignment["repository_id"]
        registration = current.repository_map.get(repository_id)
        if (registration != self.bound_repositories.get(repository_id)
                or not self.ledger.matches_assignment_scope(assignment["assignment_id"], registration)):
            raise DecisionRejected("assignment_repository_binding_changed")
        return match_current_access(original, candidate, current,
                                    recorded_grant_revision=assignment["grant_revision"])

    @staticmethod
    def _snapshot(assignment):
        return {
            "assignment_id": assignment["assignment_id"], "role": assignment["owner_role"],
            "repository_id": assignment["repository_id"], "starting_commit": assignment["starting_commit"],
            "state": assignment["state"],
        }

    def _session(self, assignment, session):
        return {**self._snapshot(assignment), "state": session["state"],
                **{key: session[key] for key in ("session_id", "turn_id", "correlation_id")
                   if session[key] is not None}}

    def _page(self, candidate, entries, key):
        from uuid import uuid4

        entries = entries[:self._PAGE_SIZE + 1]
        reply = {"items": entries[:self._PAGE_SIZE]}
        if len(entries) > self._PAGE_SIZE:
            cursor = uuid4().hex
            if len(self._cursors) >= self._MAX_CURSORS:
                del self._cursors[next(iter(self._cursors))]
            self._cursors[cursor] = (self._scope(candidate), entries[self._PAGE_SIZE - 1][key])
            reply["cursor"] = cursor
        return reply

    @staticmethod
    def _scope(candidate):
        return (candidate.author_id, candidate.app_id, candidate.command.kind,
                candidate.command.assignment_id)

    def answer(self, candidate):
        import json

        config = self.current_config()
        command = candidate.command
        if (command is None or not config.enabled or candidate.author_id not in config.operator_user_ids
                or candidate.app_id not in config.operator_app_ids):
            raise DecisionRejected("assignment_unavailable")
        after = ""
        if command.cursor:
            cursor = self._cursors.get(command.cursor)
            if cursor is None or cursor[0] != self._scope(candidate):
                raise DecisionRejected("assignment_unavailable")
            after = cursor[1]
        if command.kind == "assignments":
            entries = []
            for assignment_id in sorted(config.grant_map):
                if assignment_id <= after:
                    continue
                assignment = self.ledger.assignment_record(assignment_id)
                try:
                    self._authorize(assignment, candidate)
                except DecisionRejected:
                    continue
                entries.append(self._snapshot(assignment))
                if len(entries) > self._PAGE_SIZE:
                    break
            return self._page(candidate, entries, "assignment_id")

        assignment = self.ledger.assignment_record(command.assignment_id)
        self._authorize(assignment, candidate)
        if command.kind == "sessions":
            rows = self.ledger.assignment_sessions(command.assignment_id, after=after, limit=self._PAGE_SIZE)
            return self._page(candidate, [self._session(assignment, row) for row in rows], "session_id")
        if command.kind == "inspect":
            reply = {"assignment": self._snapshot(assignment)}
            sessions = self.ledger.assignment_sessions(command.assignment_id, limit=1)
            if sessions:
                reply["session"] = self._session(assignment, sessions[0])
            return reply
        if command.kind == "result" and assignment["result"] is not None:
            return {"assignment": self._snapshot(assignment), "outcome": json.loads(assignment["result"])}
        raise DecisionRejected("assignment_unavailable")


class ProjectLifecycle:
    """Coordinate queue admission and durable effects for one project turn at a time."""

    _READS = frozenset({"assignments", "sessions", "inspect", "result"})
    _CONTINUATIONS = frozenset({"followup", "respond"})

    def __init__(self, ledger, queue, broker, worker, current_config, stop_event):
        self.ledger = ledger
        self.queue = queue
        self.broker = broker
        self.worker = worker
        self.current_config = current_config
        self.bound_profile = current_config()
        self.stop_event = stop_event
        self.queries = AssignmentQueries(ledger, current_config)

    def _ready(self):
        try:
            config = self.current_config()
            return bool(config.enabled and self.broker.readiness()
                        and self.worker.readiness(config).get("ready") is True)
        except (OSError, RuntimeError, ValueError):
            return False

    def _authority(self, candidate, assignment):
        try:
            return self.queries._authorize(assignment, candidate)
        except (DecisionRejected, OSError, RuntimeError, ValueError):
            raise DecisionRejected("assignment_unavailable") from None

    def _reply(self, candidate, status, *, grant=None, fields=None):
        with self.ledger.transaction():
            if status == "unavailable":
                inserted = self.ledger.reject_command(candidate)
            else:
                inserted = self.ledger.claim(
                    candidate, grant_id=grant.assignment_id if grant else None,
                    grant_revision=str(grant.grant_revision) if grant else None,
                )
            if inserted:
                self.ledger.emit_reply(candidate.issue_number, candidate.command, status, **(fields or {}))

    def _query(self, candidate):
        try:
            fields = self.queries.answer(candidate)
        except DecisionRejected:
            self._reply(candidate, "unavailable")
        else:
            self._reply(candidate, "accepted", fields=fields)

    def _assign(self, candidate):
        if not candidate.command.instruction:
            self._reply(candidate, "unavailable")
            return
        try:
            current = self.current_config()
            repository_id = candidate.command.repository_id
            if current.repository_map.get(repository_id) != self.bound_profile.repository_map.get(repository_id):
                raise DecisionRejected("assignment_repository_binding_changed")
            admit_assignment(self.ledger, candidate, current, self.ledger.queued_count)
        except DecisionRejected:
            self._reply(candidate, "unavailable")

    @staticmethod
    def _worker_identity(reply, key):
        import re

        value = reply.get(key) if isinstance(reply, dict) else None
        if not isinstance(value, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", value):
            raise DecisionRejected("worker_identity_unverified")
        return value

    def _worker_request(self, assignment, operation, payload):
        reply = self.worker.request(assignment["assignment_id"], assignment["workspace_id"], operation, {
            "role": assignment["owner_role"], **payload,
        })
        profile = self.bound_profile.role_profile_map.get(assignment["owner_role"])
        if (profile is None or not isinstance(reply, dict)
                or reply.get("role_digest") != profile.definition_sha256
                or any(reply.get(key) != payload[key] for key in ("thread_id", "turn_id", "dispatch_id")
                       if key in payload)):
            raise DecisionRejected("worker_binding_unverified")
        return reply

    def busy(self):
        return self.ledger.global_busy()

    def poll(self):
        if self.stop_event.is_set():
            return
        if not self._ready():
            if self.busy():
                try:
                    self._reconcile()
                except (OSError, RuntimeError, ValueError):
                    pass
            return
        self.queue.verify_reporter()
        self._reconcile()
        for candidate in self.queue.candidates(self.ledger.seen):
            if self.stop_event.is_set() or not self._ready():
                return
            command = candidate.command
            if command is None:
                if candidate.reason == "pre_cutover":
                    with self.ledger.transaction():
                        self.ledger.claim(candidate, grant_id=None, grant_revision=None)
                continue
            if command.kind == "assign":
                self._assign(candidate)
            elif command.kind in self._READS:
                self._query(candidate)
            elif command.kind in self._CONTINUATIONS:
                if not self.busy():
                    self._continue(candidate)
            elif command.kind == "interrupt":
                self._interrupt(candidate)
        if not self.busy() and not self.stop_event.is_set():
            queued = self.ledger.queued_assignments()
            if queued:
                self._start_assignment(queued[0])
        self._deliver()

    def _emit(self, assignment, state, *, candidate=None, session=None, **fields):
        self.ledger.emit(
            assignment["command_issue"], assignment_id=assignment["assignment_id"],
            repository_id=assignment["repository_id"], starting_commit=assignment["starting_commit"],
            state=state, command_id=candidate.command.command_id if candidate else None,
            session_id=session["session_id"] if session else None, **fields,
        )

    def _uncertain(self, assignment, intent, candidate, session=None):
        with self.ledger.transaction():
            self.ledger.reconcile_intent(assignment["assignment_id"], expected_intent=intent,
                                         observed_state="uncertain")
            self._emit(assignment, "uncertain", candidate=candidate, session=session,
                       reason_code="worker_effect_unverified")

    def _start_assignment(self, assignment):
        identifier = assignment["assignment_id"]
        candidate = self.ledger.assignment_origin(identifier)
        if candidate is None or not self._ready():
            return
        if not self.ledger.is_after_cutover(candidate):
            self.ledger.transition(identifier, "blocked", reason="pre_cutover")
            return
        try:
            self._authority(candidate, assignment)
        except DecisionRejected:
            self.ledger.transition(identifier, "blocked", reason="grant_unavailable")
            return
        sessions = self.ledger.assignment_sessions(identifier, limit=1)
        if sessions:
            self._start_turn(assignment, sessions[0], candidate, claimed=True)
            return
        config = self.current_config()
        if self.ledger.live_session_count() >= config.max_live_sessions:
            return
        try:
            snapshot = self.broker.prepare(identifier, assignment["repository_id"], assignment["starting_commit"])
        except (OSError, RuntimeError, ValueError):
            return
        if not self._ready():
            return
        try:
            self._authority(candidate, assignment)
        except DecisionRejected:
            return
        try:
            self.worker.prepare_execution(identifier, snapshot.workspace_id, assignment["owner_role"])
            self._authority(candidate, assignment)
        except (OSError, RuntimeError, ValueError):
            return
        with self.ledger.transaction():
            self.ledger.set_workspace(identifier, snapshot.workspace_id)
            intent = self.ledger.reserve_operation(candidate, identifier, None, "thread_start")
            self._emit(assignment, "progress", candidate=candidate, summary="Snapshot verified")
        assignment = self.ledger.assignment_record(identifier)
        try:
            reply = self._worker_request(assignment, "thread_start", {})
            thread_id = self._worker_identity(reply, "thread_id")
        except (OSError, RuntimeError, ValueError):
            self._uncertain(assignment, intent, candidate)
            return
        self.ledger.bind_session(
            assignment_id=identifier, session_id=self._session_identifier(identifier), role=assignment["owner_role"],
            thread_id=thread_id, workflow_digest=config.workflow_bundle_sha256, expected_intent=intent,
            role_digest=reply["role_digest"],
        )
        self._start_turn(self.ledger.assignment_record(identifier),
                         self.ledger.session_record(self._session_identifier(identifier)),
                         candidate, claimed=True)

    @staticmethod
    def _session_identifier(assignment_id):
        from uuid import UUID

        # A local session identity must be reproducible after losing a create receipt.
        raw = sha256(f"codex-dot-v3/session/{assignment_id}".encode()).digest()[:16]
        return str(UUID(bytes=raw, version=4))

    def _session_profile_current(self, assignment, session):
        profile = self.current_config()
        role = profile.role_profile_map.get(assignment["owner_role"])
        return (
            role is not None and session["workflow_digest"] == profile.workflow_bundle_sha256
            and self.ledger.session_role_digest(assignment["assignment_id"], session["thread_id"])
            == role.definition_sha256
        )

    def _continue(self, candidate):
        command = candidate.command
        assignment = self.ledger.assignment_record(command.assignment_id)
        try:
            grant = self._authority(candidate, assignment)
        except DecisionRejected:
            self._reply(candidate, "unavailable")
            return
        sessions = self.ledger.assignment_sessions(command.assignment_id, limit=1)
        session = sessions[0] if sessions else None
        if (session is None or session["session_id"] != command.session_id
                or not self._session_profile_current(assignment, session)
                or (command.kind == "followup" and (session["state"] != "idle"
                    or assignment["state"] != "completed"))
                or (command.kind == "respond" and (session["state"] != "waiting"
                    or session["correlation_id"] != command.correlation_id))):
            self._reply(candidate, "unavailable")
            return
        self._start_turn(assignment, session, candidate, claimed=False, grant=grant)

    def _start_turn(self, assignment, session, candidate, *, claimed, grant=None):
        from uuid import uuid4

        if not self._ready() or self.stop_event.is_set():
            return
        try:
            if not self._session_profile_current(assignment, session):
                return
            self._authority(candidate, assignment)
        except DecisionRejected:
            return
        command = candidate.command
        identifier, session_id = assignment["assignment_id"], session["session_id"]
        try:
            self.worker.prepare_execution(identifier, assignment["workspace_id"], assignment["owner_role"])
            self._authority(candidate, assignment)
        except (OSError, RuntimeError, ValueError):
            return
        dispatch_id = str(uuid4())
        instruction = command.instruction or ""
        with self.ledger.transaction():
            if not claimed and not self.ledger.claim(
                    candidate, grant_id=grant.assignment_id, grant_revision=str(grant.grant_revision)):
                return
            if command.kind == "respond" and not self.ledger.reserve_question_response(
                    correlation_id=command.correlation_id, session_id=session_id, command_id=command.command_id):
                self.ledger.emit_reply(candidate.issue_number, command, "unavailable")
                return
            self.ledger.reserve_turn_dispatch(
                candidate, assignment_id=identifier, session_id=session_id, dispatch_id=dispatch_id,
                instruction_digest=sha256(instruction.encode()).hexdigest(), correlation_id=command.correlation_id,
            )
            intent = self.ledger.assignment_record(identifier)["effect_intent"]
            self._emit(assignment, "progress", candidate=candidate, session=session,
                       summary="Turn dispatch reserved")
        try:
            reply = self._worker_request(assignment, "turn_start", {
                "thread_id": session["thread_id"], "instruction": instruction, "dispatch_id": dispatch_id,
                **({"previous_turn_id": session["turn_id"]} if session["turn_id"] is not None else {}),
            })
            turn_id = self._worker_identity(reply, "turn_id")
        except (OSError, RuntimeError, ValueError):
            self._uncertain(assignment, intent, candidate, session)
            return
        with self.ledger.transaction():
            self.ledger.bind_turn(assignment_id=identifier, session_id=session_id,
                                  dispatch_id=dispatch_id, worker_turn_id=turn_id)
            self.ledger.emit_reply(candidate.issue_number, command, "accepted")
            self._emit(assignment, "progress", candidate=candidate, session=session,
                       turn_id=turn_id, summary="Worker acknowledged turn")

    def _interrupt(self, candidate):
        command = candidate.command
        assignment = self.ledger.assignment_record(command.assignment_id)
        try:
            grant = self._authority(candidate, assignment)
        except DecisionRejected:
            self._reply(candidate, "unavailable")
            return
        session = self.ledger.session_record(command.session_id)
        if (session is None or session["assignment_id"] != command.assignment_id
                or session["state"] != "running" or session["turn_id"] != command.turn_id
                or assignment["effect_intent"] is not None):
            self._reply(candidate, "unavailable")
            return
        with self.ledger.transaction():
            if not self.ledger.claim(candidate, grant_id=grant.assignment_id,
                                     grant_revision=str(grant.grant_revision)):
                return
            intent = self.ledger.reserve_operation(candidate, command.assignment_id, command.session_id,
                                                   "turn_interrupt")
        try:
            self._worker_request(assignment, "turn_interrupt", {
                "thread_id": session["thread_id"], "turn_id": command.turn_id,
            })
        except (OSError, RuntimeError, ValueError):
            self._uncertain(assignment, intent, candidate, session)

    def _reconcile(self):
        import json
        from datetime import UTC, datetime
        from ..adapters.protocol_v3 import parse_turn_outcome

        for assignment in self.ledger.active_assignments():
            identifier = assignment["assignment_id"]
            pending = self.ledger.pending_operation(identifier)
            if pending and pending["operation"] in {"thread_start", "turn_start"}:
                self._recover_receipt(assignment, pending)
                continue
            sessions = self.ledger.assignment_sessions(identifier, limit=1)
            if not sessions:
                continue
            session = sessions[0]
            turn_id = session["turn_id"]
            turn = self.ledger.turn_record(turn_id) if turn_id else None
            if session["state"] != "running" or turn is None:
                continue
            candidate = self.ledger.command_candidate(self.ledger.command_issue(turn["command_id"]))
            try:
                self._authority(candidate, assignment)
            except DecisionRejected:
                authorized = False
            else:
                authorized = self._session_profile_current(assignment, session)
            started = datetime.fromisoformat(turn["created_at"].replace("Z", "+00:00"))
            over_time = (datetime.now(UTC) - started).total_seconds() >= self.current_config().runtime_limit_seconds
            if not pending and (not authorized or over_time):
                self._policy_interrupt(assignment, session, candidate, turn_id)
                pending = self.ledger.pending_operation(identifier)
            try:
                reply = self._worker_request(assignment, "turn_inspect", {
                    "thread_id": session["thread_id"], "turn_id": turn_id,
                })
                if self._worker_identity(reply, "turn_id") != turn_id:
                    continue
                state = reply.get("state")
                if state not in {"completed", "interrupted", "failed"}:
                    continue
                outcome = None
                if authorized and state == "completed":
                    try:
                        outcome = parse_turn_outcome(json.dumps(reply.get("outcome")))
                    except ValueError:
                        state = "failed"
                    else:
                        state = {"result": "completed", "waiting": "waiting", "blocked": "blocked"}[outcome["kind"]]
                if not authorized or pending and pending["operation"] == "policy_interrupt":
                    state = "blocked"
                    outcome = None
            except (OSError, RuntimeError, ValueError):
                continue
            with self.ledger.transaction():
                serialized = json.dumps(outcome, ensure_ascii=False) if outcome is not None else None
                correlation = self.ledger.finish_turn(turn_id, state=state, outcome=serialized)
                if pending:
                    current = self.ledger.assignment_record(identifier)
                    self.ledger.reconcile_intent(identifier, expected_intent=current["effect_intent"],
                                                 observed_state="running", clear_intent=True)
                    if pending["operation"] == "turn_interrupt":
                        interrupt = self.ledger.command_candidate(pending["issue_number"])
                        self.ledger.emit_reply(interrupt.issue_number, interrupt.command,
                                               "accepted" if state == "interrupted" else "unavailable")
                self.ledger.transition(identifier, state, result=serialized)
                if authorized:
                    summary = None if outcome is None else (
                        outcome.get("summary") or outcome.get("question") or outcome.get("explanation")
                    )
                    self._emit(assignment, state, candidate=candidate, session=session, turn_id=turn_id,
                               correlation_id=correlation, summary=summary)

    def _policy_interrupt(self, assignment, session, candidate, turn_id):
        identifier = assignment["assignment_id"]
        intent = self.ledger.reserve_operation(candidate, identifier, session["session_id"], "policy_interrupt")
        try:
            self._worker_request(assignment, "turn_interrupt", {
                "thread_id": session["thread_id"], "turn_id": turn_id,
            })
        except (OSError, RuntimeError, ValueError):
            self._uncertain(assignment, intent, candidate, session)

    def _recover_receipt(self, assignment, pending):
        identifier = assignment["assignment_id"]
        session_id = self._session_identifier(identifier)
        candidate = self.ledger.command_candidate(pending["issue_number"])
        intent = assignment["effect_intent"]
        try:
            if pending["operation"] == "thread_start":
                receipt = self._worker_request(assignment, "thread_reconcile", {})
                if (receipt.get("assignment_id") != identifier
                        or receipt.get("workspace_id") != assignment["workspace_id"]):
                    raise DecisionRejected("worker_binding_unverified")
                thread_id = self._worker_identity(receipt, "thread_id")
                self.ledger.bind_session(
                    assignment_id=identifier, session_id=session_id, role=assignment["owner_role"],
                    thread_id=thread_id, workflow_digest=self.bound_profile.workflow_bundle_sha256,
                    expected_intent=intent, role_digest=receipt["role_digest"],
                )
                return
            session = self.ledger.session_record(session_id)
            if session is None or not session["turn_id"]:
                raise DecisionRejected("worker_binding_unverified")
            dispatch_id = session["turn_id"]
            receipt = self._worker_request(assignment, "turn_reconcile", {
                "thread_id": session["thread_id"], "dispatch_id": dispatch_id,
            })
            turn_id = self._worker_identity(receipt, "turn_id")
        except (OSError, RuntimeError, ValueError):
            if assignment["state"] != "uncertain":
                self._uncertain(assignment, intent, candidate)
            return
        with self.ledger.transaction():
            self.ledger.bind_turn(assignment_id=identifier, session_id=session_id,
                                  dispatch_id=dispatch_id, worker_turn_id=turn_id)
            self.ledger.emit_reply(candidate.issue_number, candidate.command, "accepted")
            self._emit(assignment, "progress", candidate=candidate, session=session, turn_id=turn_id,
                       summary="Recovered exact worker receipt")

    def _deliver(self):
        from ..adapters.protocol_v3 import parse_report

        config = self.current_config()
        for event in self.ledger.pending_events():
            if self.stop_event.is_set() or not self._ready():
                return
            report = parse_report(event["body"])
            candidate = self.ledger.command_candidate(event["issue_number"])
            if (candidate is None or candidate.author_id not in config.operator_user_ids
                    or candidate.app_id not in config.operator_app_ids):
                continue
            identifiers = set()
            if "assignment_id" in report:
                identifiers.add(report["assignment_id"])
            if "assignment" in report:
                identifiers.add(report["assignment"]["assignment_id"])
            if report.get("status") == "accepted" and candidate.command.kind in {
                    "assign", "followup", "respond", "interrupt"}:
                identifiers.add(candidate.command.assignment_id or candidate.command.command_id)
            identifiers.update(item["assignment_id"] for item in report.get("items", ()))
            try:
                for identifier in identifiers:
                    self._authority(candidate, self.ledger.assignment_record(identifier))
            except DecisionRejected:
                continue
            if self.queue.deliver(event["issue_number"], event["body"]):
                with self.ledger.transaction():
                    self.ledger.mark_delivered(event["event_id"])
