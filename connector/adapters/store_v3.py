"""Additive V3 ledger tables with fail-closed schema validation."""

import json
import re
from contextlib import nullcontext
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


def has_project_execution_risk(store):
    """Keep legacy dispatch gated across disabling a previously active profile."""
    db = store.connection
    names = {row[0] for row in db.execute(
        "SELECT name FROM sqlite_master WHERE type='table' AND name GLOB 'v3_*'"
    )}
    if not names:
        return False
    if not {"v3_assignments", "v3_sessions"} <= names:
        return True
    return db.execute(
        "SELECT 1 FROM v3_assignments WHERE effect_intent IS NOT NULL OR state IN ('running','uncertain') "
        "UNION ALL SELECT 1 FROM v3_sessions WHERE state IN ('running','uncertain') LIMIT 1"
    ).fetchone() is not None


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

    def command_candidate(self, issue_number):
        """Return the originally claimed command with verified issue provenance."""
        row = self.db.execute(
            "SELECT issue_number,payload,author_id,app_id FROM v3_commands "
            "WHERE issue_number=? AND repository_id=?",
            (issue_number, self.repository_id),
        ).fetchone()
        if row is None or row["payload"] is None:
            return None
        try:
            command = parse_command(row["payload"])
        except ValueError as error:
            raise StoreError("stored V3 command is invalid") from error
        return Candidate(row["issue_number"], command=command,
                         author_id=row["author_id"], app_id=row["app_id"])

    def command_issue(self, command_id):
        row = self.db.execute(
            "SELECT issue_number FROM v3_commands WHERE repository_id=? AND command_id=?",
            (self.repository_id, command_id),
        ).fetchone()
        return None if row is None else row["issue_number"]

    def assignment_issue(self, assignment_id):
        row = self.db.execute(
            "SELECT command_issue FROM v3_assignments WHERE assignment_id=?",
            (assignment_id,),
        ).fetchone()
        return None if row is None else row["command_issue"]

    def global_busy(self):
        """Report whether a V3 execution intent or worker turn may be active."""
        return self.db.execute(
            "SELECT 1 FROM v3_assignments WHERE effect_intent IS NOT NULL "
            "UNION ALL SELECT 1 FROM v3_sessions WHERE state IN ('running','uncertain') "
            "UNION ALL SELECT 1 FROM v3_turns WHERE state IN ('dispatching','uncertain') LIMIT 1"
        ).fetchone() is not None

    def queued_assignments(self):
        return self.db.execute(
            "SELECT * FROM v3_assignments WHERE state='queued' ORDER BY created_at,assignment_id"
        ).fetchall()

    def reserve_operation(self, candidate, assignment_id, session_id, operation):
        """Persist a command effect before creating/resuming a thread or dispatching a turn."""
        if operation not in {"thread_start", "turn_start", "turn_interrupt", "policy_interrupt"}:
            raise ValueError("invalid V3 operation")
        if candidate.command is None:
            raise StoreError("V3 operation has no parsed command")
        allowed_kinds = {
            "thread_start": {"assign"},
            "turn_start": {"assign", "followup", "respond"},
            "turn_interrupt": {"interrupt"},
            "policy_interrupt": {"assign", "followup", "respond"},
        }
        if candidate.command.kind not in allowed_kinds[operation]:
            raise StoreError("V3 command is invalid for this operation")
        intent = f"{operation}:{candidate.command.command_id}"
        with self._transaction_if_needed():
            assignment = self.assignment_record(assignment_id)
            claimed = self.command_candidate(candidate.issue_number)
            if (assignment is None or claimed != candidate
                    or candidate.command.assignment_id not in (None, assignment_id)
                    or operation == "policy_interrupt" and assignment["state"] != "running"):
                raise StoreError("V3 operation command binding mismatch")
            if session_id is not None:
                session = self.session_record(session_id)
                if session is None or session["assignment_id"] != assignment_id:
                    raise StoreError("V3 operation session binding mismatch")
            if not self.reserve_intent(assignment_id, intent):
                raise StoreError("V3 operation is already reserved")
            if operation in {"turn_start", "turn_interrupt"}:
                self.db.execute(
                    "UPDATE v3_assignments SET state='running',updated_at=? WHERE assignment_id=?",
                    (_timestamp(), assignment_id),
                )
        return intent

    def pending_operation(self, assignment_id):
        row = self.db.execute(
            "SELECT assignment_id,effect_intent,state,workspace_id FROM v3_assignments "
            "WHERE assignment_id=?",
            (assignment_id,),
        ).fetchone()
        if row is None or row["effect_intent"] is None:
            return None
        operation, separator, command_id = row["effect_intent"].partition(":")
        if not separator or operation not in {"thread_start", "turn_start", "turn_interrupt", "policy_interrupt"}:
            raise StoreError("invalid durable V3 operation")
        issue = self.command_issue(command_id)
        if issue is None:
            raise StoreError("durable V3 operation command is missing")
        return {"assignment_id": assignment_id, "operation": operation,
                "command_id": command_id, "issue_number": issue,
                "state": row["state"], "workspace_id": row["workspace_id"]}

    def bind_session(self, *, assignment_id, session_id, role, thread_id, workflow_digest,
                     expected_intent):
        """Commit observed worker thread identity and clear its create reservation."""
        with self._transaction_if_needed():
            assignment = self.assignment_record(assignment_id)
            if assignment is None or assignment["effect_intent"] != expected_intent:
                raise StoreError("V3 thread intent changed before binding")
            operation = expected_intent.split(":", 1)[0]
            if (operation != "thread_start"
                    or expected_intent.split(":", 1)[1] != assignment_id):
                raise StoreError("V3 intent is not the assignment thread start")
            self.create_session(session_id=session_id, assignment_id=assignment_id, role=role,
                                thread_id=thread_id, workflow_digest=workflow_digest)
            self.db.execute(
                "UPDATE v3_assignments SET effect_intent=NULL,state='queued',updated_at=? "
                "WHERE assignment_id=? AND effect_intent=?",
                (_timestamp(), assignment_id, expected_intent),
            )

    def reserve_turn_dispatch(self, candidate, *, assignment_id, session_id, dispatch_id,
                              instruction_digest, correlation_id=None):
        """Atomically reserve the command effect and durable turn before worker dispatch."""
        if candidate.command is None:
            raise StoreError("V3 turn command is unavailable")
        with self._transaction_if_needed():
            self.reserve_operation(candidate, assignment_id, session_id, "turn_start")
            self.begin_turn(
                turn_id=dispatch_id, session_id=session_id,
                command_id=candidate.command.command_id, kind=candidate.command.kind,
                instruction_digest=instruction_digest, correlation_id=correlation_id,
            )
        return dispatch_id

    def bind_turn(self, *, assignment_id, session_id, dispatch_id, worker_turn_id):
        """Replace a durable client dispatch identity with the observed worker turn ID."""
        if not isinstance(worker_turn_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", worker_turn_id):
            raise StoreError("invalid observed worker turn")
        with self._transaction_if_needed():
            assignment = self.assignment_record(assignment_id)
            session = self.session_record(session_id)
            turn = self.db.execute("SELECT * FROM v3_turns WHERE turn_id=?", (dispatch_id,)).fetchone()
            if (assignment is None or session is None or session["assignment_id"] != assignment_id
                    or assignment["effect_intent"] is None
                    or not assignment["effect_intent"].startswith("turn_start:")
                    or turn is None or turn["session_id"] != session_id or turn["state"] != "dispatching"
                    or assignment["effect_intent"].split(":", 1)[1] != turn["command_id"]):
                raise StoreError("V3 turn binding changed before acknowledgment")
            if worker_turn_id != dispatch_id and self.db.execute(
                    "SELECT 1 FROM v3_turns WHERE turn_id=?", (worker_turn_id,)).fetchone():
                raise StoreError("worker turn identity is already bound")
            self.db.execute("UPDATE v3_turns SET turn_id=?,updated_at=? WHERE turn_id=?",
                            (worker_turn_id, _timestamp(), dispatch_id))
            self.db.execute("UPDATE v3_sessions SET turn_id=? WHERE session_id=?",
                            (worker_turn_id, session_id))
            self.db.execute("UPDATE v3_assignments SET effect_intent=NULL,updated_at=? "
                            "WHERE assignment_id=?", (_timestamp(), assignment_id))

    def assignment_snapshot(self, assignment):
        return {"assignment_id": assignment["assignment_id"], "role": assignment["owner_role"],
                "repository_id": assignment["repository_id"], "starting_commit": assignment["starting_commit"],
                "state": assignment["state"]}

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

    def reject_command(self, candidate):
        """Record a denied issue without reserving the supplied command ID."""
        if self.seen(candidate.issue_number):
            return False
        self.db.execute(
            "INSERT INTO v3_commands VALUES(?,?,?,?,?,?,?,?,?,?)",
            (candidate.issue_number, self.repository_id, None, serialize_command(candidate.command),
             "unavailable", candidate.author_id, candidate.app_id, None, None, _timestamp()),
        )
        return True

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
        if row[0] in {"failed", "interrupted"} or (
                row[0] == "completed" and not (
                    state == "running" and self.db.execute(
                        "SELECT 1 FROM v3_assignments WHERE assignment_id=? AND effect_intent IS NOT NULL",
                        (assignment_id,),
                    ).fetchone()
                )):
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

    def _transaction_if_needed(self):
        return nullcontext() if self.db.in_transaction else self.transaction()

    def queued_count(self):
        return self.db.execute("SELECT COUNT(*) FROM v3_assignments WHERE state='queued'").fetchone()[0]

    def open_assignment_count(self):
        return self.db.execute(
            "SELECT COUNT(*) FROM v3_assignments a WHERE a.state IN ('queued','running','uncertain') "
            "OR EXISTS (SELECT 1 FROM v3_sessions s WHERE s.assignment_id=a.assignment_id "
            "AND s.state IN ('idle','running','waiting','uncertain'))"
        ).fetchone()[0]

    def live_session_count(self):
        return self.db.execute(
            "SELECT COUNT(*) FROM v3_sessions WHERE state IN ('idle','running','waiting','uncertain')"
        ).fetchone()[0]

    def active_assignments(self):
        return self.db.execute(
            "SELECT * FROM v3_assignments WHERE state IN ('running','uncertain') "
            "OR effect_intent IS NOT NULL ORDER BY updated_at,assignment_id"
        ).fetchall()

    def turn_record(self, turn_id):
        return self.db.execute("SELECT * FROM v3_turns WHERE turn_id=?", (turn_id,)).fetchone()

    def set_workspace(self, assignment_id, workspace_id):
        if not isinstance(workspace_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,128}", workspace_id):
            raise ValueError("invalid workspace identity")
        cursor = self.db.execute(
            "UPDATE v3_assignments SET workspace_id=?,updated_at=? "
            "WHERE assignment_id=? AND workspace_id IS NULL AND state='queued'",
            (workspace_id, _timestamp(), assignment_id),
        )
        return cursor.rowcount == 1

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

    def finish_assignment_turn(self, *, assignment_id, turn_id, state, outcome=None,
                               reason_code=None, command_id=None):
        """Persist the outcome and its original-issue/command-issue reports together."""
        if state not in {"completed", "partial", "waiting", "blocked", "uncertain", "failed", "interrupted"}:
            raise ValueError("invalid V3 assignment outcome")
        with self._transaction_if_needed():
            assignment = self.assignment_record(assignment_id)
            turn = self.db.execute(
                "SELECT t.session_id,t.command_id FROM v3_turns t "
                "JOIN v3_sessions s ON s.session_id=t.session_id "
                "WHERE t.turn_id=? AND s.assignment_id=?",
                (turn_id, assignment_id),
            ).fetchone()
            if assignment is None or turn is None:
                raise StoreError("V3 completion binding is unavailable")
            correlation_id = self.finish_turn(turn_id, state=state, outcome=outcome)
            value = None
            if outcome is not None:
                try:
                    value = parse_turn_outcome(outcome)
                except ValueError:
                    raise StoreError("invalid V3 outcome") from None
            summary = None
            if value is not None:
                summary = value.get("summary") or value.get("question") or value.get("explanation")
                reason_code = value.get("reason_code", reason_code)
            assignment_state = "completed" if state == "partial" else state
            self.transition(assignment_id, assignment_state, result=outcome, reason=reason_code)
            event_state = "completed" if state in {"completed", "partial"} else state
            event_command = command_id or turn["command_id"]
            self.emit(
                assignment["command_issue"], assignment_id=assignment_id,
                repository_id=assignment["repository_id"], starting_commit=assignment["starting_commit"],
                state=event_state, summary=summary, reason_code=reason_code,
                command_id=event_command, session_id=turn["session_id"], turn_id=turn_id,
                correlation_id=correlation_id,
            )
            if command_id:
                command_issue = self.command_issue(command_id)
                if command_issue is not None and command_issue != assignment["command_issue"]:
                    command = self.command_candidate(command_issue)
                    self.emit_reply(
                        command_issue, command.command, "accepted",
                        assignment=self.assignment_snapshot(self.assignment_record(assignment_id)),
                        **({"outcome": value} if value is not None and value["kind"] != "waiting"
                           and value["kind"] != "blocked" else {}),
                    )
            return correlation_id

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
                                 "AND state NOT IN ('failed','interrupted')",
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
