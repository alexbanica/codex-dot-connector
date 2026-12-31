"""Additive V3 ledger tables with fail-closed schema validation."""

import json
import re
from uuid import uuid4

from ..domain.v3 import Candidate
from .protocol_v3 import parse_command, parse_event, parse_report, parse_turn_outcome, serialize_command, serialize_event
from .store import StoreError, _timestamp

_DDL = {
    "v3_commands": "CREATE TABLE v3_commands (issue_number INTEGER PRIMARY KEY, repository_id INTEGER NOT NULL, command_id TEXT UNIQUE, payload TEXT, reason TEXT, author_id INTEGER, app_id INTEGER, grant_id TEXT, grant_revision TEXT, created_at TEXT NOT NULL)",
    "v3_assignments": "CREATE TABLE v3_assignments (assignment_id TEXT PRIMARY KEY, command_issue INTEGER NOT NULL REFERENCES v3_commands(issue_number), grant_id TEXT NOT NULL, grant_revision TEXT NOT NULL, repository_id TEXT NOT NULL, starting_commit TEXT NOT NULL, workspace_id TEXT, owner_role TEXT NOT NULL, state TEXT NOT NULL, parent_id TEXT, dependency_ids TEXT NOT NULL, effect_intent TEXT, result TEXT, reason TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_sessions": "CREATE TABLE v3_sessions (session_id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL REFERENCES v3_assignments(assignment_id), role TEXT NOT NULL, thread_id TEXT UNIQUE, turn_id TEXT, state TEXT NOT NULL, workflow_digest TEXT NOT NULL)",
    "v3_turns": "CREATE TABLE v3_turns (turn_id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES v3_sessions(session_id), command_id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, state TEXT NOT NULL, instruction_digest TEXT NOT NULL, outcome TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_questions": "CREATE TABLE v3_questions (correlation_id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES v3_sessions(session_id), turn_id TEXT NOT NULL REFERENCES v3_turns(turn_id), question TEXT NOT NULL, state TEXT NOT NULL, response_command_id TEXT UNIQUE, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_approvals": "CREATE TABLE v3_approvals (assignment_id TEXT NOT NULL REFERENCES v3_assignments(assignment_id), kind TEXT NOT NULL, grant_revision TEXT NOT NULL, artifact_digest TEXT NOT NULL, spec_digest TEXT, request_id TEXT NOT NULL, principal_id INTEGER NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(assignment_id,kind,artifact_digest))",
    "v3_outbox": "CREATE TABLE v3_outbox (event_id TEXT PRIMARY KEY, issue_number INTEGER NOT NULL REFERENCES v3_commands(issue_number), sequence INTEGER NOT NULL, body TEXT NOT NULL, created_at TEXT NOT NULL, delivered_at TEXT, UNIQUE(issue_number,sequence))",
}


class V3Store:
    def __init__(self, store, repository_id):
        self.store, self.db, self.repository_id = store, store.connection, repository_id
        if self.db.in_transaction:
            self._migrate()
        else:
            with store.transaction():
                self._migrate()

    def _migrate(self):
        self._validate_legacy_store()
        marker = self.db.execute("SELECT value FROM meta WHERE key='v3' ").fetchone()
        present = dict(self.db.execute("SELECT name,sql FROM sqlite_master WHERE type='table' AND name GLOB 'v3_*'"))
        version = f"2/{self.repository_id}"
        previous_version = f"1/{self.repository_id}"
        beta1 = {name: ddl for name, ddl in _DDL.items() if name not in {"v3_turns", "v3_questions"}}
        if marker is not None or present:
            if marker is None or (
                (marker[0], present) != (version, _DDL)
                and (marker[0], present) != (previous_version, beta1)
            ):
                raise StoreError("incompatible V3 ledger")
            if self.db.execute("PRAGMA foreign_key_check").fetchone():
                raise StoreError("invalid V3 ledger reference")
            if marker[0] == previous_version:
                for name in ("v3_turns", "v3_questions"):
                    self.db.execute(_DDL[name])
                self.db.execute("UPDATE meta SET value=? WHERE key='v3'", (version,))
            return
        for ddl in _DDL.values():
            self.db.execute(ddl)
        self.db.execute("INSERT INTO meta(key,value) VALUES('v3',?)", (version,))

    def _validate_legacy_store(self):
        if self.db.execute("PRAGMA user_version").fetchone()[0] != 1:
            raise StoreError("unsupported legacy ledger version")
        if self.db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise StoreError("ledger integrity check failed")
        expected_columns = {
            "jobs": ["job_id", "repository_id", "issue_number", "state", "reason", "thread_id", "turn_id",
                     "dispatch_intent", "result_code", "evidence_code", "created_at", "updated_at"],
            "outbox": ["event_id", "job_id", "issue_number", "body", "created_at", "delivered_at"],
            "meta": ["key", "value"],
        }
        for table, columns in expected_columns.items():
            actual = [row[1] for row in self.db.execute(f"PRAGMA table_info({table})")]
            if actual != columns:
                raise StoreError("incompatible legacy ledger")
        v2_marker = self.db.execute("SELECT value FROM meta WHERE key='sessions'").fetchone()
        v2_tables = dict(self.db.execute("SELECT name,sql FROM sqlite_master WHERE type='table' AND name GLOB 'v2_*'"))
        if v2_marker is not None or v2_tables:
            from .session_store import _TABLES
            expected = {name: f"CREATE TABLE {name} ({columns})" for name, columns in _TABLES.items()}
            if v2_marker is None or v2_marker[0] != f"1/{self.repository_id}" or v2_tables != expected:
                raise StoreError("incompatible V2 ledger")
            if self.db.execute("PRAGMA foreign_key_check").fetchone():
                raise StoreError("invalid V2 ledger reference")

    def seen(self, number):
        return self.db.execute("SELECT 1 FROM v3_commands WHERE issue_number=?", (number,)).fetchone() is not None

    def claim(self, candidate, *, grant_id, grant_revision):
        number, command, reason = candidate.issue_number, candidate.command, candidate.reason
        if self.seen(number):
            return False
        command_id = command.command_id if command else None
        if command_id and self.db.execute("SELECT 1 FROM v3_commands WHERE command_id=?", (command_id,)).fetchone():
            command, command_id, reason = None, None, "duplicate_command_id"
        self.db.execute("INSERT INTO v3_commands VALUES(?,?,?,?,?,?,?,?,?,?)",
                        (number, self.repository_id, command_id, serialize_command(command) if command else None,
                         reason, candidate.author_id, candidate.app_id, grant_id, grant_revision, _timestamp()))
        return reason is None

    def assignment(self, *, assignment_id, issue_number, grant_id, grant_revision, repository_id,
                   starting_commit, role, parent_id=None, dependency_ids=(), workspace_id=None):
        if not re.fullmatch(r"[0-9a-f]{40,64}", starting_commit) or not role or not grant_id or not grant_revision:
            raise ValueError("invalid assignment authority")
        self.db.execute("INSERT INTO v3_assignments VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)",
                        (assignment_id, issue_number, grant_id, grant_revision, repository_id,
                         starting_commit, workspace_id, role, "queued", parent_id,
                         json.dumps(list(dependency_ids)), None, None, None, _timestamp(), _timestamp()))

    def transition(self, assignment_id, state, *, result=None, reason=None):
        if state not in {"queued", "running", "waiting", "blocked", "uncertain", "completed", "failed", "interrupted"}:
            raise ValueError("invalid assignment state")
        row = self.db.execute("SELECT state FROM v3_assignments WHERE assignment_id=?", (assignment_id,)).fetchone()
        if row is None:
            raise StoreError("assignment not found")
        if row[0] in {"completed", "failed", "interrupted"}:
            raise StoreError("terminal assignment cannot be changed")
        self.db.execute("UPDATE v3_assignments SET state=?,result=?,reason=?,updated_at=? WHERE assignment_id=?",
                        (state, result, reason, _timestamp(), assignment_id))

    def emit(self, issue_number, *, assignment_id, repository_id, starting_commit, state,
             summary=None, reason_code=None, command_id=None, session_id=None, turn_id=None,
             correlation_id=None):
        if not self.db.in_transaction:
            with self.transaction():
                return self.emit(issue_number, assignment_id=assignment_id, repository_id=repository_id,
                                 starting_commit=starting_commit, state=state, summary=summary,
                                 reason_code=reason_code, command_id=command_id, session_id=session_id,
                                 turn_id=turn_id, correlation_id=correlation_id)
        sequence = self.db.execute("SELECT COALESCE(MAX(sequence),0)+1 FROM v3_outbox WHERE issue_number=?", (issue_number,)).fetchone()[0]
        event_id, now = str(uuid4()), _timestamp()
        body = serialize_event(event_id=event_id, timestamp=now, sequence=sequence,
                               assignment_id=assignment_id, state=state, repository_id=repository_id,
                               starting_commit=starting_commit, summary=summary, reason_code=reason_code,
                               command_id=command_id, session_id=session_id, turn_id=turn_id,
                               correlation_id=correlation_id)
        payload = parse_event(body)
        if payload["event_id"] != event_id or payload["sequence"] != sequence:
            raise StoreError("event identity mismatch")
        self.db.execute("INSERT INTO v3_outbox VALUES(?,?,?,?,?,NULL)", (event_id, issue_number, sequence, body, now))
        return event_id

    def emit_reply(self, issue_number, command, status, **fields):
        if not self.db.in_transaction:
            with self.transaction():
                return self.emit_reply(issue_number, command, status, **fields)
        sequence = self.db.execute(
            "SELECT COALESCE(MAX(sequence),0)+1 FROM v3_outbox WHERE issue_number=?",
            (issue_number,),
        ).fetchone()[0]
        event_id, now = str(uuid4()), _timestamp()
        body = json.dumps({
            **fields, "version": 3, "producer": "codex-dot-connector-v3", "event_id": event_id,
            "timestamp": now, "sequence": sequence, "command_id": command.command_id,
            "kind": command.kind, "status": status,
        }, ensure_ascii=False, separators=(",", ":"), sort_keys=True)
        parse_report(body)
        self.db.execute("INSERT INTO v3_outbox VALUES(?,?,?,?,?,NULL)",
                        (event_id, issue_number, sequence, body, now))
        return event_id

    def pending_events(self):
        rows = self.db.execute("SELECT event_id,issue_number,sequence,body FROM v3_outbox "
                               "WHERE delivered_at IS NULL ORDER BY rowid").fetchall()
        for row in rows:
            try:
                event = parse_report(row["body"])
            except Exception as error:
                raise StoreError("invalid durable V3 event") from error
            if event["event_id"] != row["event_id"] or event["sequence"] != row["sequence"]:
                raise StoreError("durable V3 event identity mismatch")
        return rows

    def mark_delivered(self, event_id):
        self.db.execute("UPDATE v3_outbox SET delivered_at=? WHERE event_id=?", (_timestamp(), event_id))

    def transaction(self):
        return self.store.transaction()

    def assignment_record(self, assignment_id):
        return self.db.execute("SELECT * FROM v3_assignments WHERE assignment_id=?", (assignment_id,)).fetchone()

    def assignment_origin(self, assignment_id):
        row = self.db.execute(
            "SELECT c.issue_number,c.author_id,c.app_id,c.payload FROM v3_commands c "
            "JOIN v3_assignments a ON a.command_issue=c.issue_number "
            "WHERE a.assignment_id=? AND c.repository_id=? AND c.command_id=a.assignment_id",
            (assignment_id, self.repository_id),
        ).fetchone()
        if row is None:
            return None
        return Candidate(row["issue_number"], command=parse_command(row["payload"]),
                         author_id=row["author_id"], app_id=row["app_id"])

    def assignment_sessions(self, assignment_id, *, after="", limit=20):
        if type(limit) is not int or not 1 <= limit <= 20:
            raise ValueError("invalid session page size")
        return self.db.execute(
            "SELECT s.*, q.correlation_id FROM v3_sessions s "
            "LEFT JOIN v3_questions q ON q.session_id=s.session_id AND q.state='pending' "
            "WHERE s.assignment_id=? AND s.session_id>? ORDER BY s.session_id LIMIT ?",
            (assignment_id, after, limit + 1),
        ).fetchall()

    def create_session(self, *, session_id, assignment_id, role, thread_id, workflow_digest):
        """Persist the complete worker binding before any turn is dispatched."""
        if not re.fullmatch(r"[0-9a-f]{64}", workflow_digest):
            raise ValueError("invalid workflow digest")
        self.db.execute(
            "INSERT INTO v3_sessions VALUES(?,?,?,?,?,?,?)",
            (session_id, assignment_id, role, thread_id, None, "idle", workflow_digest),
        )

    def session_record(self, session_id):
        return self.db.execute("SELECT * FROM v3_sessions WHERE session_id=?", (session_id,)).fetchone()

    def begin_turn(self, *, turn_id, session_id, command_id, kind, instruction_digest, correlation_id=None):
        """Atomically reserve one turn and bind its command before dispatch."""
        if kind not in {"assign", "followup", "respond"} or not re.fullmatch(r"[0-9a-f]{64}", instruction_digest):
            raise ValueError("invalid turn binding")
        if not self.db.in_transaction:
            with self.transaction():
                return self.begin_turn(turn_id=turn_id, session_id=session_id, command_id=command_id,
                                       kind=kind, instruction_digest=instruction_digest,
                                       correlation_id=correlation_id)
        session = self.session_record(session_id)
        if session is None or session["state"] != "idle":
            raise StoreError("session is not available for a turn")
        outstanding = self.db.execute(
            "SELECT correlation_id,state,response_command_id FROM v3_questions "
            "WHERE session_id=? AND state IN ('pending','reserved') ORDER BY created_at DESC LIMIT 1",
            (session_id,),
        ).fetchone()
        if kind == "respond":
            if (outstanding is None or outstanding["state"] != "reserved"
                    or outstanding["correlation_id"] != correlation_id
                    or outstanding["response_command_id"] != command_id):
                raise StoreError("response does not match the reserved question")
        elif outstanding is not None:
            raise StoreError("outstanding question requires its correlated response")
        now = _timestamp()
        self.db.execute("INSERT INTO v3_turns VALUES(?,?,?,?,?,?,?,?,?)",
                        (turn_id, session_id, command_id, kind, "dispatching", instruction_digest,
                         None, now, now))
        self.db.execute("UPDATE v3_sessions SET turn_id=?,state='running' WHERE session_id=?",
                        (turn_id, session_id))
        if kind == "respond":
            self.db.execute("UPDATE v3_questions SET state='consumed',updated_at=? WHERE correlation_id=?",
                            (now, correlation_id))

    def finish_turn(self, turn_id, *, state, outcome=None):
        """Persist the observed turn result and release capacity for idle/waiting work."""
        if state not in {"completed", "partial", "waiting", "blocked", "uncertain", "failed", "interrupted"}:
            raise ValueError("invalid turn outcome state")
        if outcome is not None and (not isinstance(outcome, str) or len(outcome.encode("utf-8")) > 32768):
            raise ValueError("invalid turn outcome")
        question = None
        if state == "waiting":
            waiting = parse_turn_outcome(outcome)
            if waiting["kind"] != "waiting":
                raise ValueError("waiting turn requires a validated question")
            question = waiting["question"]
        if not self.db.in_transaction:
            with self.transaction():
                return self.finish_turn(turn_id, state=state, outcome=outcome)
        turn = self.db.execute("SELECT session_id,state FROM v3_turns WHERE turn_id=?", (turn_id,)).fetchone()
        if turn is None or turn["state"] != "dispatching":
            raise StoreError("turn is not awaiting an outcome")
        now = _timestamp()
        self.db.execute("UPDATE v3_turns SET state=?,outcome=?,updated_at=? WHERE turn_id=?",
                        (state, outcome, now, turn_id))
        session_state = "waiting" if state == "waiting" else ("uncertain" if state == "uncertain" else "idle")
        self.db.execute("UPDATE v3_sessions SET state=? WHERE session_id=?",
                        (session_state, turn["session_id"]))
        if question is not None:
            correlation_id = str(uuid4())
            self._insert_question(correlation_id=correlation_id, session_id=turn["session_id"],
                                  turn_id=turn_id, question=question)
            return correlation_id

    def _insert_question(self, *, correlation_id, session_id, turn_id, question):
        now = _timestamp()
        self.db.execute("INSERT INTO v3_questions VALUES(?,?,?,?,?,?,?,?)",
                        (correlation_id, session_id, turn_id, question, "pending", None, now, now))

    def reserve_question_response(self, *, correlation_id, session_id, command_id):
        """Claim the exact outstanding question once, before response dispatch."""
        if not self.db.in_transaction:
            with self.transaction():
                return self.reserve_question_response(correlation_id=correlation_id,
                                                      session_id=session_id, command_id=command_id)
        cursor = self.db.execute(
            "UPDATE v3_questions SET state='reserved',response_command_id=?,updated_at=? "
            "WHERE correlation_id=? AND session_id=? AND state='pending'",
            (command_id, _timestamp(), correlation_id, session_id),
        )
        if cursor.rowcount != 1:
            return False
        self.db.execute("UPDATE v3_sessions SET state='idle' WHERE session_id=? AND state='waiting'",
                        (session_id,))
        return True

    def assignments(self, *, after="", limit=20):
        if type(limit) is not int or not 1 <= limit <= 100:
            raise ValueError("invalid page size")
        return self.db.execute("SELECT * FROM v3_assignments WHERE assignment_id>? ORDER BY assignment_id LIMIT ?",
                               (after, limit + 1)).fetchall()

    def reserve_intent(self, assignment_id, intent):
        if not isinstance(intent, str) or not intent or len(intent) > 64:
            raise ValueError("invalid effect intent")
        cursor = self.db.execute("UPDATE v3_assignments SET effect_intent=?,updated_at=? "
                                 "WHERE assignment_id=? AND effect_intent IS NULL "
                                 "AND state NOT IN ('completed','failed','interrupted')",
                                 (intent, _timestamp(), assignment_id))
        return cursor.rowcount == 1

    def reconcile_intent(self, assignment_id, *, expected_intent, observed_state, clear_intent=False):
        if observed_state not in {"queued", "running", "waiting", "blocked", "uncertain", "completed", "failed", "interrupted"}:
            raise ValueError("invalid observed state")
        row = self.assignment_record(assignment_id)
        if row is None:
            raise StoreError("assignment not found")
        if row["state"] in {"completed", "failed", "interrupted"}:
            raise StoreError("terminal assignment cannot be reconciled")
        if not isinstance(expected_intent, str) or row["effect_intent"] != expected_intent:
            raise StoreError("effect intent changed before reconciliation")
        if observed_state == "uncertain" and clear_intent:
            raise ValueError("uncertain effects must retain their intent")
        if observed_state != "uncertain" and not clear_intent:
            raise ValueError("verified effect outcomes must clear their intent")
        self.db.execute("UPDATE v3_assignments SET state=?,effect_intent=?,updated_at=? WHERE assignment_id=?",
                        (observed_state, None if clear_intent else expected_intent, _timestamp(), assignment_id))
