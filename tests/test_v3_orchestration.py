import unittest
from dataclasses import replace

from connector.application.orchestration_v3 import ApprovalGates, DecisionRejected


class ApprovalGateTests(unittest.TestCase):
    def setUp(self):
        self.gates = ApprovalGates("assignment", "grant-1").observe("spec-1")

    def approve(self, gates):
        return gates.approve(
            gates.request, author_id=5, authorized_approver_id=5,
            current_grant_revision="grant-1",
        )

    def test_separate_approvals_and_exact_launch_reservation(self):
        with self.assertRaises(DecisionRejected):
            self.gates.observe("spec-1", "plan-1").request_plan(
                "plan-request", readiness_digest="plan-1",
            )
        spec = self.approve(self.gates.request_spec("spec-request"))
        plan = spec.observe("spec-1", "plan-1")
        with self.assertRaises(DecisionRejected):
            plan.request_plan("plan-request", readiness_digest="plan-2")
        approved = self.approve(plan.request_plan("plan-request", readiness_digest="plan-1"))
        with self.assertRaises(DecisionRejected):
            approved.reserve_launch(current_grant_revision="grant-2")
        reserved = approved.reserve_launch(current_grant_revision="grant-1")
        with self.assertRaises(DecisionRejected):
            reserved.reserve_launch(current_grant_revision="grant-1")

    def test_wrong_approver_and_mismatched_correlation_are_rejected(self):
        pending = self.gates.request_spec("spec-request")
        for author, response, revision in (
            (6, pending.request, "grant-1"),
            (5, pending.request, "grant-2"),
            (5, replace(pending.request, correlation_id="stale"), "grant-1"),
            (5, replace(pending.request, assignment_id="other"), "grant-1"),
        ):
            with self.subTest(author=author, response=response, revision=revision):
                with self.assertRaises(DecisionRejected):
                    pending.approve(response, author_id=author, authorized_approver_id=5,
                                    current_grant_revision=revision)

    def test_revision_invalidates_affected_approvals(self):
        spec = self.approve(self.gates.request_spec("spec-request"))
        plan = spec.observe("spec-1", "plan-1").request_plan(
            "plan-request", readiness_digest="plan-1",
        )
        approved = self.approve(plan)
        revised_plan = approved.observe("spec-1", "plan-2")
        self.assertEqual(revised_plan.approved_spec, "spec-1")
        self.assertIsNone(revised_plan.approved_plan)
        revised_spec = plan.observe("spec-2", "plan-1")
        self.assertIsNone(revised_spec.approved_spec)
        self.assertIsNone(revised_spec.request)


class SchedulingTests(unittest.TestCase):
    def test_dependency_requires_verified_same_grant_handoff(self):
        from connector.application.orchestration_v3 import Dependency, DependencyState, dependency_state

        child = Dependency("grant", "1", (), "completed", True)
        root = Dependency("grant", "1", ("child",), "queued")
        items = {"root": root, "child": child}
        self.assertEqual(dependency_state("root", items), DependencyState.READY)
        items["child"] = replace(child, handoff_verified=False)
        self.assertEqual(dependency_state("root", items), DependencyState.BLOCKED)
        items["child"] = replace(child, integration_required=True)
        self.assertEqual(dependency_state("root", items), DependencyState.BLOCKED)
        items["child"] = replace(child, state="awaiting_merge", integration_required=True)
        self.assertEqual(dependency_state("root", items), DependencyState.BLOCKED)
        items["child"] = replace(child, state="waiting")
        self.assertEqual(dependency_state("root", items), DependencyState.WAITING)
        items["child"] = replace(child, state="uncertain")
        self.assertEqual(dependency_state("root", items), DependencyState.BLOCKED)
        items["child"] = replace(child, dependencies=("root",))
        with self.assertRaisesRegex(DecisionRejected, "dependency_cycle"):
            dependency_state("root", items)
        items["child"] = replace(child, grant_revision="2")
        with self.assertRaisesRegex(DecisionRejected, "dependency_grant_mismatch"):
            dependency_state("root", items)

    def test_limits_are_independent_and_legacy_turns_are_exclusive(self):
        from connector.application.orchestration_v3 import Capacity

        limits = Capacity(2, 4, 6)
        self.assertFalse(limits.can_dispatch("developer", (), legacy_busy=True, role_limit=1))
        self.assertFalse(limits.can_dispatch("developer", ("developer",), legacy_busy=False, role_limit=1))
        self.assertTrue(limits.can_dispatch("developer", ("explorer",), legacy_busy=False, role_limit=1))
        self.assertFalse(limits.can_dispatch("developer", ("explorer", "explorer"),
                                             legacy_busy=False, role_limit=1))
        self.assertFalse(limits.can_create_session(4))
        self.assertTrue(limits.can_create_session(3))
        self.assertFalse(limits.can_admit(6))
        self.assertTrue(limits.can_admit(5))


class AssignmentQueryTests(unittest.TestCase):
    def setUp(self):
        import tempfile
        from hashlib import sha256
        from pathlib import Path
        from uuid import uuid4
        from connector.adapters.repositories_v3 import RepositoryRegistration
        from connector.adapters.store import Store
        from connector.adapters.store_v3 import V3Store
        from connector.application.orchestration_v3 import AssignmentQueries
        from connector.config import AssignmentGrantV3, V3Config
        from connector.domain.v3 import Candidate, Command

        self.temp = tempfile.TemporaryDirectory()
        path = Path(self.temp.name) / "ledger.sqlite3"
        Store.initialize(path)
        self.store = Store(path)
        self.addCleanup(self.store.close)
        self.addCleanup(self.temp.cleanup)
        self.ledger = V3Store(self.store, 7)
        self.assignment_id = str(uuid4())
        self.commit = "a" * 40
        self.instruction = ""
        self.revision = "1"
        self.grant = AssignmentGrantV3(
            self.assignment_id, sha256(self.instruction.encode()).hexdigest(), "fixture", self.commit,
            frozenset({"explorer"}), frozenset({"read"}), 1, 4, 9,
        )
        self.registration = RepositoryRegistration(
            "fixture", "https://github.com/example-org/example-repo", "123", frozenset({self.commit}),
        )
        self.current = [V3Config(
            enabled=True, operator_user_ids=frozenset({4}), operator_app_ids=frozenset({9}),
            repositories=(self.registration,), grants=(self.grant,),
        )]
        self.original = Candidate(5, command=Command(
            "assign", self.assignment_id, role="explorer", repository_id="fixture", revision=self.commit,
        ), author_id=4, app_id=9)
        self.ledger.claim(self.original, grant_id=self.assignment_id, grant_revision=self.revision)
        self.ledger.assignment(
            assignment_id=self.assignment_id, issue_number=5, grant_id=self.assignment_id,
            grant_revision=self.revision, repository_id="fixture", starting_commit=self.commit, role="explorer",
        )
        self.ledger.bind_assignment_scope(self.assignment_id, self.registration)
        self.queries = AssignmentQueries(self.ledger, lambda: self.current[0])
        self.Candidate, self.Command, self.uuid4 = Candidate, Command, uuid4

    def test_revoked_revision_and_other_principal_disclose_no_assignment(self):
        from connector.application.orchestration_v3 import DecisionRejected

        query = self.Candidate(6, command=self.Command("inspect", str(self.uuid4()),
                                                       assignment_id=self.assignment_id),
                               author_id=4, app_id=9)
        changed = replace(self.grant, grant_revision=2)
        self.current[0] = replace(self.current[0], grants=(changed,))
        with self.assertRaisesRegex(DecisionRejected, "assignment_unavailable"):
            self.queries.answer(query)
        self.current[0] = replace(self.current[0], grants=(self.grant,))
        stranger = replace(query, author_id=8)
        with self.assertRaisesRegex(DecisionRejected, "assignment_unavailable"):
            self.queries.answer(stranger)

    def test_canonical_repository_change_after_reopen_cannot_disclose_existing_assignment(self):
        from connector.adapters.store import Store
        from connector.adapters.store_v3 import V3Store
        from connector.application.orchestration_v3 import AssignmentQueries, DecisionRejected

        changed = replace(self.registration, canonical_remote="https://github.com/example-org/fork", provider_id="456")
        self.current[0] = replace(self.current[0], repositories=(changed,))
        from connector.config import ControllerConfig, RoleProfileV3
        from connector.controller import native_assignment_authorized

        profile = replace(self.current[0], role_profiles=(RoleProfileV3("explorer", "b" * 64),))
        startup = ControllerConfig("org", "repo", 7, 9, 10, frozenset({4}), frozenset({9}), v3=profile)
        reopened = Store(self.store.path)
        try:
            recovered = V3Store(reopened, 7)
            self.assertFalse(native_assignment_authorized(
                self.store.path, startup, startup, self.assignment_id, "explorer",
            ))
            old_config = replace(startup, v3=replace(profile, repositories=(self.registration,)))
            from concurrent.futures import ThreadPoolExecutor

            with ThreadPoolExecutor(max_workers=1) as tool_reader:
                allowed = tool_reader.submit(
                    native_assignment_authorized, self.store.path, old_config, old_config,
                    self.assignment_id, "explorer",
                )
                self.assertTrue(allowed.result(timeout=3))
            queries = AssignmentQueries(V3Store(reopened, 7), lambda: self.current[0])
            candidate = self.Candidate(6, command=self.Command(
                "inspect", str(self.uuid4()), assignment_id=self.assignment_id,
            ), author_id=4, app_id=9)
            with self.assertRaisesRegex(DecisionRejected, "assignment_repository_binding_changed"):
                queries.answer(candidate)
        finally:
            reopened.close()

    def test_cursor_is_bound_to_query_scope_and_authorized_owner(self):
        from connector.application.orchestration_v3 import DecisionRejected

        for index in range(21):
            self.ledger.create_session(
                session_id=f"session_{index:02d}", assignment_id=self.assignment_id, role="explorer",
                thread_id=f"thread_{index:02d}", workflow_digest="b" * 64,
            )
        first = self.Candidate(6, command=self.Command("sessions", str(self.uuid4()),
                                                       assignment_id=self.assignment_id),
                               author_id=4, app_id=9)
        page = self.queries.answer(first)
        self.assertEqual(len(page["items"]), 20)
        self.assertIn("cursor", page)
        next_query = replace(first, command=replace(first.command, command_id=str(self.uuid4()),
                                                    cursor=page["cursor"]))
        next_page = self.queries.answer(next_query)
        self.assertEqual(len(next_page["items"]), 1)
        stranger = replace(next_query, author_id=8)
        with self.assertRaisesRegex(DecisionRejected, "assignment_unavailable"):
            self.queries.answer(stranger)
        wrong_kind = replace(next_query, command=replace(next_query.command, kind="assignments",
                                                          assignment_id=None))
        with self.assertRaisesRegex(DecisionRejected, "assignment_unavailable"):
            self.queries.answer(wrong_kind)
