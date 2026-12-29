import json
import unittest

from connector.adapters.protocol_v2 import (
    ProtocolError, parse_command, serialize_command, parse_output, serialize_event,
)
from connector.domain.sessions import Command, Output, Snapshot

CID = "01234567-89ab-4cde-8fab-0123456789ab"
SID = "11234567-89ab-4cde-8fab-0123456789ab"


def event(**fields):
    return json.loads(serialize_event(event_id=CID, timestamp="2026-12-29T12:00:00Z",
                                      sequence=1, command_id=CID, session_id=SID, **fields))


class ProtocolV2Tests(unittest.TestCase):
    def test_roundtrip_all_operations(self):
        for command in [
            Command("create", CID, SID), Command("create", CID, SID, "hello"),
            Command("list", CID), Command("list", CID, after_session_id=SID),
            Command("inspect", CID, SID), Command("resume", CID, SID),
            Command("send", CID, SID, "é" * 2048), Command("respond", CID, SID, "answer", SID),
            Command("interrupt", CID, SID, turn_id="turn-1"),
        ]:
            self.assertEqual(parse_command(serialize_command(command)), command)

    def test_strict_json_and_bounds(self):
        payload = dict(version=2, kind="send", command_id=CID, session_id=SID, instruction="text")
        for extra in (dict(version=True), dict(version=2.0), dict(kind=[]), dict(kind="probe"),
                      dict(instruction=" "), dict(instruction="é"*2049), dict(instruction="\ud800"),
                      dict(instruction=None), dict(session_id=CID.upper()), dict(command_id="bad"),
                      dict(extra=1), dict(kind="respond"), dict(kind="list")):
            with self.assertRaises(ProtocolError):
                parse_command(json.dumps(payload | extra))
        for value in (b"\xff", " " * 8193, '{"version":2,"version":2}', "[]" , "[" * 2000):
            with self.assertRaises(ProtocolError):
                parse_command(value)

    def test_output_schema_and_disclosure(self):
        self.assertEqual(parse_output('{"disposition":"question","text":"Which?"}'), Output("question", "Which?"))
        for text in ("password: a", "/home/user", "x.local", "a" * 2049, "ghp_foo", "192.168.1.1", " "):
            with self.assertRaises(ProtocolError):
                parse_output(json.dumps({"disposition": "result", "text": text}))
        for raw in ('{"disposition":"result","text":"x","extra":1}', '{"disposition":[],"text":"x"}'):
            with self.assertRaises(ProtocolError):
                parse_output(raw)

    def test_event_envelope(self):
        data = event(state="awaiting_input", correlation_id=CID, question="Which?")
        self.assertEqual(data["producer"], "codex-dot-connector-v2")
        snapshot = Snapshot(SID, "awaiting_input", correlation_id=CID, question="Which?")
        self.assertEqual(event(state="completed", snapshot=snapshot)["snapshot"]["question"], "Which?")
        for fields in (dict(thread_id="../unsafe"), dict(snapshot={"secret": 1}),
                       dict(sessions=[{"session_id": SID, "state": "idle", "raw": 1}]),
                       dict(sessions=[{"session_id": SID, "state": "idle"}]*21),
                       dict(next_cursor=SID), dict(evidence_codes=["turn_completed"]*2),
                       dict(evidence_codes=["raw"]), dict(reason_code="raw"), dict(blocker="x"),
                       dict(snapshot=Snapshot(SID, "completed", summary="/private"))):
            with self.assertRaises(ValueError):
                event(state="completed", **fields)
