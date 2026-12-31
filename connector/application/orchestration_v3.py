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
        if not ledger.claim(candidate, grant_id=grant.assignment_id, grant_revision=revision):
            return False
        ledger.assignment(
            assignment_id=command.command_id, issue_number=candidate.issue_number,
            grant_id=grant.assignment_id, grant_revision=revision,
            repository_id=grant.repository_id, starting_commit=grant.starting_commit,
            role=command.role,
        )
    return True


class AssignmentQueries:
    """Answer authorized reads from durable state with bounded opaque pages."""

    _PAGE_SIZE = 20
    _MAX_CURSORS = 128

    def __init__(self, ledger, current_config):
        self.ledger = ledger
        self.current_config = current_config
        self._cursors = {}

    def _authorize(self, assignment, candidate):
        if assignment is None:
            raise DecisionRejected("assignment_unavailable")
        original = self.ledger.assignment_origin(assignment["assignment_id"])
        if original is None:
            raise DecisionRejected("assignment_unavailable")
        return match_current_access(original, candidate, self.current_config(),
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
