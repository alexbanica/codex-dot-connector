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
