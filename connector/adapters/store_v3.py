"""Additive V3 ledger tables with fail-closed schema validation."""

import json
import re
from uuid import uuid4

from .protocol_v3 import parse_command, parse_event, serialize_command, serialize_event
from .store import StoreError, _timestamp

_DDL = {
    "v3_commands": "CREATE TABLE v3_commands (issue_number INTEGER PRIMARY KEY, repository_id INTEGER NOT NULL, command_id TEXT UNIQUE, payload TEXT, reason TEXT, author_id INTEGER, app_id INTEGER, grant_id TEXT, grant_revision TEXT, created_at TEXT NOT NULL)",
    "v3_assignments": "CREATE TABLE v3_assignments (assignment_id TEXT PRIMARY KEY, command_issue INTEGER NOT NULL REFERENCES v3_commands(issue_number), grant_id TEXT NOT NULL, grant_revision TEXT NOT NULL, repository_id TEXT NOT NULL, starting_commit TEXT NOT NULL, workspace_id TEXT, owner_role TEXT NOT NULL, state TEXT NOT NULL, parent_id TEXT, dependency_ids TEXT NOT NULL, effect_intent TEXT, result TEXT, reason TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_sessions": "CREATE TABLE v3_sessions (session_id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL REFERENCES v3_assignments(assignment_id), role TEXT NOT NULL, thread_id TEXT UNIQUE, turn_id TEXT, state TEXT NOT NULL, workflow_digest TEXT NOT NULL)",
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
        version = f"1/{self.repository_id}"
        if marker is not None or present:
            if marker is None or marker[0] != version or present != _DDL:
                raise StoreError("incompatible V3 ledger")
            if self.db.execute("PRAGMA foreign_key_check").fetchone():
                raise StoreError("invalid V3 ledger reference")
            return
        if self.db.execute("PRAGMA integrity_check").fetchone()[0] != "ok":
            raise StoreError("ledger integrity check failed")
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
             summary=None, reason_code=None):
        if not self.db.in_transaction:
            with self.transaction():
                return self.emit(issue_number, assignment_id=assignment_id, repository_id=repository_id,
                                 starting_commit=starting_commit, state=state, summary=summary,
                                 reason_code=reason_code)
        sequence = self.db.execute("SELECT COALESCE(MAX(sequence),0)+1 FROM v3_outbox WHERE issue_number=?", (issue_number,)).fetchone()[0]
        event_id, now = str(uuid4()), _timestamp()
        body = serialize_event(event_id=event_id, timestamp=now, sequence=sequence,
                               assignment_id=assignment_id, state=state, repository_id=repository_id,
                               starting_commit=starting_commit, summary=summary, reason_code=reason_code)
        payload = parse_event(body)
        if payload["event_id"] != event_id or payload["sequence"] != sequence:
            raise StoreError("event identity mismatch")
        self.db.execute("INSERT INTO v3_outbox VALUES(?,?,?,?,?,NULL)", (event_id, issue_number, sequence, body, now))
        return event_id

    def pending_events(self):
        rows = self.db.execute("SELECT event_id,issue_number,sequence,body FROM v3_outbox "
                               "WHERE delivered_at IS NULL ORDER BY rowid").fetchall()
        for row in rows:
            try:
                event = parse_event(row["body"])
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
