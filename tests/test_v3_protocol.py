import json
import unittest
from uuid import uuid4

from connector.adapters import protocol_v3


class ProtocolV3Tests(unittest.TestCase):
    def test_round_trip(self):
        value = {"version": 3, "kind": "assign", "command_id": str(uuid4()),
                 "role": "developer", "repository_id": "fixture", "revision": "a" * 40}
        command = protocol_v3.parse_command(json.dumps(value))
        self.assertEqual(command.kind, "assign")
        self.assertEqual(protocol_v3.parse_command(protocol_v3.serialize_command(command)), command)

    def test_rejects_bad_version_duplicate_and_untrusted_fields(self):
        base = {"version": 3, "kind": "assignments", "command_id": str(uuid4())}
        for raw in (json.dumps(base | {"version": True}),
                    json.dumps(base).replace("\"kind\":", "\"kind\":\"assignments\",\"kind\":"),
                    json.dumps(base | {"remote_url": "https://example.invalid"})):
            with self.subTest(raw=raw), self.assertRaises(protocol_v3.ProtocolError):
                protocol_v3.parse_command(raw)

    def test_variants_reject_cross_kind_fields_and_bad_kind_types(self):
        base = {"version": 3, "kind": "assignments", "command_id": str(uuid4())}
        with self.assertRaises(protocol_v3.ProtocolError):
            protocol_v3.parse_command(json.dumps(base | {"role": "developer"}))
        with self.assertRaises(protocol_v3.ProtocolError):
            protocol_v3.parse_command(json.dumps(base | {"kind": []}))

    def test_beta2_rejects_reserved_approval_commands(self):
        assignment_id, correlation_id = str(uuid4()), str(uuid4())
        approval = {"version": 3, "kind": "approve_spec", "command_id": str(uuid4()),
                    "assignment_id": assignment_id, "correlation_id": correlation_id,
                    "artifact_digest": "a" * 64, "grant_revision": "grant-7"}
        with self.assertRaises(protocol_v3.ProtocolError):
            protocol_v3.parse_command(json.dumps(approval))
        followup = {"version": 3, "kind": "followup", "command_id": str(uuid4()),
                    "assignment_id": assignment_id, "instruction": "continue"}
        with self.assertRaises(protocol_v3.ProtocolError):
            protocol_v3.parse_command(json.dumps(followup))

    def test_rejects_oversize(self):
        with self.assertRaises(protocol_v3.ProtocolError):
            protocol_v3.parse_command(" " * (protocol_v3.MAX_COMMAND_BYTES + 1))

    def test_event_round_trip_checks_persisted_identifiers(self):
        event_id, assignment_id = str(uuid4()), str(uuid4())
        body = protocol_v3.serialize_event(event_id=event_id, timestamp="2026-12-31T12:00:00Z",
            sequence=2, assignment_id=assignment_id, state="progress", repository_id="fixture",
            starting_commit="b" * 40, summary="started")
        parsed = protocol_v3.parse_event(body)
        self.assertEqual((parsed["event_id"], parsed["sequence"]), (event_id, 2))

    def test_turn_outcome_variants_and_evidence_paths_are_strict(self):
        result = {"kind": "result", "status": "partial", "summary": "Two findings",
                  "evidence": [{"path": "connector/a.py", "start_line": 2, "end_line": 4}]}
        self.assertEqual(protocol_v3.parse_turn_outcome(json.dumps(result)), result)
        waiting = {"kind": "waiting", "question": "Which target should I inspect?"}
        self.assertEqual(protocol_v3.parse_turn_outcome(json.dumps(waiting)), waiting)
        blocked = {"kind": "blocked", "reason_code": "grant_revoked", "explanation": "Grant unavailable"}
        self.assertEqual(protocol_v3.parse_turn_outcome(json.dumps(blocked)), blocked)
        for path in ("../secret", "/etc/passwd", "a//b", "a\\b"):
            invalid = result | {"evidence": [{"path": path}]}
            with self.subTest(path=path), self.assertRaises(protocol_v3.ProtocolError):
                protocol_v3.parse_turn_outcome(json.dumps(invalid))


if __name__ == "__main__":
    unittest.main()
