import unittest

from connector.adapters.records import claimed_job
from connector.domain.lifecycle import JobClaim, JobIdentity, JobState, StatusEvent


class JobLifecycleTests(unittest.TestCase):
    def test_claim_is_created_from_legacy_ledger_record(self):
        claim = claimed_job({
            "job_id": "11111111-1111-4111-8111-111111111111",
            "repository_id": 9,
            "issue_number": 12,
            "state": "running",
            "reason": None,
            "thread_id": "thread-1",
            "turn_id": None,
            "dispatch_intent": 1,
        })
        self.assertEqual(claim.identity, JobIdentity("11111111-1111-4111-8111-111111111111", 9, 12))
        self.assertTrue(claim.dispatch_intent)
        self.assertEqual(claim.transition(JobState.SUCCEEDED).state, JobState.SUCCEEDED)

    def test_terminal_and_illegal_transitions_are_enforced(self):
        claim = JobClaim(JobIdentity("job", 1, 2), JobState.ACCEPTED, None, None, None, False)
        self.assertFalse(claim.state.terminal)
        self.assertEqual(claim.transition(JobState.RUNNING).state, JobState.RUNNING)
        with self.assertRaises(ValueError):
            claim.transition(JobState.SUCCEEDED)
        completed = claim.transition(JobState.RUNNING).transition(JobState.SUCCEEDED)
        with self.assertRaises(ValueError):
            completed.transition(JobState.RUNNING)

    def test_status_event_has_immutable_protocol_fields(self):
        event = StatusEvent("job", 2, JobState.RUNNING, evidence_codes=("turn_id_recorded",))
        self.assertEqual(event.state.value, "running")
        self.assertEqual(event.evidence_codes, ("turn_id_recorded",))


if __name__ == "__main__":
    unittest.main()
