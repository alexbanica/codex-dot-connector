import json
import unittest

from connector.adapters.protocol import (
    MAX_REQUEST_BYTES,
    REQUEST_TITLE_PREFIX,
    ProtocolError,
    build_status_event,
    parse_job_body,
    serialize_status,
    validate_issue,
)

JOB_ID = "01234567-89ab-4cde-8fab-0123456789ab"
EVENT_ID = "11234567-89ab-4cde-8fab-0123456789ab"


class RequestTests(unittest.TestCase):
    def body(self, **overrides):
        value = {"version": 1, "job_id": JOB_ID, "kind": "probe"}
        value.update(overrides)
        return json.dumps(value)

    def test_accepts_exact_probe(self):
        self.assertEqual(parse_job_body(self.body()).job_id, JOB_ID)

    def test_rejects_duplicate_keys_and_extra_fields(self):
        bodies = (
            '{"version":1,"version":1,"job_id":"' + JOB_ID + '","kind":"probe"}',
            self.body(extra="x"),
        )
        for body in bodies:
            with self.subTest(body=body), self.assertRaises(ProtocolError):
                parse_job_body(body)

    def test_rejects_non_integer_versions_and_unsupported_values(self):
        for version in (True, 1.0, "1"):
            with self.subTest(version=version), self.assertRaises(ProtocolError):
                parse_job_body(self.body(version=version))
        with self.assertRaises(ProtocolError) as error:
            parse_job_body(self.body(version=2))
        self.assertEqual(error.exception.code, "unsupported_version")

    def test_rejects_noncanonical_or_non_v4_ids_and_other_kinds(self):
        for job_id in (JOB_ID.upper(), "01234567-89ab-1cde-8fab-0123456789ab", "bad"):
            with self.subTest(job_id=job_id), self.assertRaises(ProtocolError):
                parse_job_body(self.body(job_id=job_id))
        with self.assertRaises(ProtocolError) as error:
            parse_job_body(self.body(kind="other"))
        self.assertEqual(error.exception.code, "unsupported_kind")

    def test_enforces_body_limit_and_utf8(self):
        with self.assertRaises(ProtocolError):
            parse_job_body(b" " * (MAX_REQUEST_BYTES + 1))
        with self.assertRaises(ProtocolError):
            parse_job_body(b"\xff")

    def issue(self, **overrides):
        issue = {
            "state": "open",
            "title": REQUEST_TITLE_PREFIX + "probe",
            "user": {"id": 42},
            "body": self.body(),
        }
        issue.update(overrides)
        return issue

    def test_checks_author_and_optional_app_attribution(self):
        self.assertEqual(validate_issue(self.issue(), {42}).job_id, JOB_ID)
        with self.assertRaises(ProtocolError) as error:
            validate_issue(self.issue(), {7})
        self.assertEqual(error.exception.code, "unauthorized_author")
        attributed = self.issue(performed_via_github_app={"id": 9})
        self.assertEqual(validate_issue(attributed, {42}, {9}).job_id, JOB_ID)
        with self.assertRaises(ProtocolError) as error:
            validate_issue(attributed, {42}, {10})
        self.assertEqual(error.exception.code, "unauthorized_app")

    def test_rejects_pull_requests_and_closed_issues(self):
        with self.assertRaises(ProtocolError) as error:
            validate_issue(self.issue(pull_request={"url": "x"}), {42})
        self.assertEqual(error.exception.code, "pull_request")
        with self.assertRaises(ProtocolError) as error:
            validate_issue(self.issue(state="closed"), {42})
        self.assertEqual(error.exception.code, "issue_not_open")


class StatusTests(unittest.TestCase):
    def event(self, **overrides):
        values = {
            "producer": "connector-test",
            "timestamp": "2026-12-28T12:00:00Z",
            "event_id": EVENT_ID,
            "job_id": JOB_ID,
            "state": "succeeded",
            "thread_id": "thread-abc",
            "result_code": "CODEX_DOT_PROBE_OK",
            "evidence_codes": ["app_server_completed", "marker_verified"],
        }
        values.update(overrides)
        return build_status_event(**values)

    def test_status_has_only_allowlisted_fields_and_is_deterministic(self):
        event = self.event()
        self.assertEqual(json.loads(serialize_status(event)), event)
        self.assertNotIn("body", event)
        self.assertEqual(serialize_status(event), serialize_status(event))

    def test_rejection_envelope_can_omit_invalid_job_id(self):
        event = self.event(
            job_id=None, state="rejected", result_code="request_rejected",
            reason_code="invalid_body", thread_id=None, evidence_codes=[],
        )
        self.assertNotIn("job_id", event)
        self.assertEqual(event["reason_code"], "invalid_body")

    def test_records_opaque_turn_identifier(self):
        event = self.event(turn_id="turn-123")
        self.assertEqual(event["turn_id"], "turn-123")
        with self.assertRaises(ValueError):
            self.event(turn_id="/private/workspace")

    def test_rejects_unbounded_codes_and_non_utc_timestamps(self):
        for change in ({"result_code": "submitted text"}, {"timestamp": "2026-12-28T12:00:00+02:00"}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                self.event(**change)


if __name__ == "__main__":
    unittest.main()
