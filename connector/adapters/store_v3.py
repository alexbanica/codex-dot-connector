"""Additive V3 ledger tables with fail-closed schema validation."""

import json
import re
import secrets
import sqlite3
from contextlib import closing, nullcontext
from uuid import uuid4

from ..domain.v3 import Candidate, issue_creation_time
from .protocol_v3 import parse_command, parse_event, parse_report, parse_turn_outcome, serialize_command, serialize_event
from .store import ControllerLock, StoreError, _Transaction, _timestamp

_DDL = {
    "v3_commands": "CREATE TABLE v3_commands (issue_number INTEGER PRIMARY KEY, repository_id INTEGER NOT NULL, command_id TEXT UNIQUE, payload TEXT, reason TEXT, author_id INTEGER, app_id INTEGER, grant_id TEXT, grant_revision TEXT, created_at TEXT NOT NULL)",
    "v3_assignments": "CREATE TABLE v3_assignments (assignment_id TEXT PRIMARY KEY, command_issue INTEGER NOT NULL REFERENCES v3_commands(issue_number), grant_id TEXT NOT NULL, grant_revision TEXT NOT NULL, repository_id TEXT NOT NULL, starting_commit TEXT NOT NULL, workspace_id TEXT, owner_role TEXT NOT NULL, state TEXT NOT NULL, parent_id TEXT, dependency_ids TEXT NOT NULL, effect_intent TEXT, result TEXT, reason TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_sessions": "CREATE TABLE v3_sessions (session_id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL REFERENCES v3_assignments(assignment_id), role TEXT NOT NULL, thread_id TEXT UNIQUE, turn_id TEXT, state TEXT NOT NULL, workflow_digest TEXT NOT NULL)",
    "v3_turns": "CREATE TABLE v3_turns (turn_id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES v3_sessions(session_id), command_id TEXT NOT NULL UNIQUE, kind TEXT NOT NULL, state TEXT NOT NULL, instruction_digest TEXT NOT NULL, outcome TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_questions": "CREATE TABLE v3_questions (correlation_id TEXT PRIMARY KEY, session_id TEXT NOT NULL REFERENCES v3_sessions(session_id), turn_id TEXT NOT NULL REFERENCES v3_turns(turn_id), question TEXT NOT NULL, state TEXT NOT NULL, response_command_id TEXT UNIQUE, created_at TEXT NOT NULL, updated_at TEXT NOT NULL)",
    "v3_approvals": "CREATE TABLE v3_approvals (assignment_id TEXT NOT NULL REFERENCES v3_assignments(assignment_id), kind TEXT NOT NULL, grant_revision TEXT NOT NULL, artifact_digest TEXT NOT NULL, spec_digest TEXT, request_id TEXT NOT NULL, principal_id INTEGER NOT NULL, created_at TEXT NOT NULL, PRIMARY KEY(assignment_id,kind,artifact_digest))",
    "v3_outbox": "CREATE TABLE v3_outbox (event_id TEXT PRIMARY KEY, issue_number INTEGER NOT NULL REFERENCES v3_commands(issue_number), sequence INTEGER NOT NULL, body TEXT NOT NULL, created_at TEXT NOT NULL, delivered_at TEXT, UNIQUE(issue_number,sequence))",
}

_OWNERSHIP_DDL = {
    "v3_worker_bindings": (
        "CREATE TABLE v3_worker_bindings (worker_id TEXT PRIMARY KEY, store_id TEXT NOT NULL UNIQUE, "
        "incarnation_id TEXT NOT NULL)"
    ),
    "v3_ownership": (
        "CREATE TABLE v3_ownership (assignment_id TEXT PRIMARY KEY REFERENCES v3_assignments(assignment_id), "
        "worker_id TEXT NOT NULL REFERENCES v3_worker_bindings(worker_id), "
        "generation INTEGER NOT NULL CHECK(generation > 0))"
    ),
    "v3_worker_operations": (
        "CREATE TABLE v3_worker_operations (operation_id TEXT PRIMARY KEY, "
        "assignment_id TEXT NOT NULL REFERENCES v3_ownership(assignment_id), "
        "generation INTEGER NOT NULL, request_digest TEXT NOT NULL, response TEXT)"
    ),
    "v3_issue_origins": (
        "CREATE TABLE v3_issue_origins (issue_number INTEGER PRIMARY KEY REFERENCES v3_commands(issue_number), "
        "node_id TEXT NOT NULL UNIQUE, created_at TEXT NOT NULL)"
    ),
}


_SESSION_PROFILES_DDL = (
    "CREATE TABLE v3_session_profiles (session_id TEXT PRIMARY KEY REFERENCES v3_sessions(session_id), "
    "role_digest TEXT NOT NULL)"
)


_ASSIGNMENT_SCOPE_DDL = (
    "CREATE TABLE v3_assignment_scopes (assignment_id TEXT PRIMARY KEY REFERENCES v3_assignments(assignment_id), "
    "repository_scope TEXT NOT NULL)"
)


_OPERATION_KEY = "PRIMARY KEY (assignment_id,generation,operation_id)"
_DRAFT_OPERATIONS = _OWNERSHIP_DDL["v3_worker_operations"]
_OWNERSHIP_DDL["v3_worker_operations"] = (
    _DRAFT_OPERATIONS.replace("operation_id TEXT PRIMARY KEY", "operation_id TEXT NOT NULL")[:-1]
    + ", " + _OPERATION_KEY + ")"
)
_DRAFT_WORKER_OPERATIONS = (
    "CREATE TABLE operations (operation_id TEXT PRIMARY KEY, assignment_id TEXT NOT NULL, "
    "generation INTEGER NOT NULL, request_digest TEXT NOT NULL, response TEXT)"
)
_WORKER_OPERATIONS = (
    _DRAFT_WORKER_OPERATIONS.replace("operation_id TEXT PRIMARY KEY", "operation_id TEXT NOT NULL")[:-1]
    + ", " + _OPERATION_KEY + ")"
)


def _upgrade_operation_key(db, table, ddl):
    db.execute(f"ALTER TABLE {table} RENAME TO {table}_draft")
    db.execute(ddl)
    db.execute(f"INSERT INTO {table} SELECT * FROM {table}_draft")
    db.execute(f"DROP TABLE {table}_draft")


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
        version = f"6/{self.repository_id}"
        pinned_profile = f"5/{self.repository_id}"
        earlier = f"4/{self.repository_id}"
        draft = f"3/{self.repository_id}"
        beta4 = f"2/{self.repository_id}"
        beta1 = f"1/{self.repository_id}"
        previous_schema = _DDL | _OWNERSHIP_DDL
        profile_schema = previous_schema | {"v3_session_profiles": _SESSION_PROFILES_DDL}
        complete_schema = profile_schema | {"v3_assignment_scopes": _ASSIGNMENT_SCOPE_DDL}
        known_schemas = {
            version: complete_schema,
            pinned_profile: profile_schema,
            earlier: previous_schema,
            draft: previous_schema | {"v3_worker_operations": _DRAFT_OPERATIONS},
            beta4: _DDL,
            beta1: {name: ddl for name, ddl in _DDL.items() if name not in {"v3_turns", "v3_questions"}},
        }
        if marker is not None or present:
            if marker is None or known_schemas.get(marker[0]) != present:
                raise StoreError("incompatible V3 ledger")
            if self.db.execute("PRAGMA foreign_key_check").fetchone():
                raise StoreError("invalid V3 ledger reference")
            for name, ddl in complete_schema.items():
                if name not in present:
                    self.db.execute(ddl)
            if marker[0] == draft:
                _upgrade_operation_key(self.db, "v3_worker_operations", complete_schema["v3_worker_operations"])
            if marker[0] != version:
                self.db.execute("UPDATE meta SET value=? WHERE key='v3'", (version,))
            return
        for ddl in complete_schema.values():
            self.db.execute(ddl)
        self.db.execute("INSERT INTO meta(key,value) VALUES('v3',?)", (version,))

    def install_cutover(self, timestamp):
        """Install the immutable inclusive admission cutoff for this queue."""
        issue_creation_time(timestamp)
        with self.store.transaction():
            existing = self.cutover()
            if existing is None:
                self.db.execute("INSERT INTO meta(key,value) VALUES('v3_cutover',?)", (timestamp,))
            elif existing != timestamp:
                raise StoreError("V3 queue cutover cannot change")

    def cutover(self):
        row = self.db.execute("SELECT value FROM meta WHERE key='v3_cutover'").fetchone()
        return None if row is None else row[0]

    def is_after_cutover(self, candidate):
        cutoff = self.cutover()
        return cutoff is None or (
            candidate.issue_created_at is not None
            and issue_creation_time(candidate.issue_created_at) > issue_creation_time(cutoff)
        )

    def register_worker(self, worker_id, store_id, incarnation_id):
        """Record a worker after its authenticated storage binding has been verified."""
        with self.store.transaction():
            binding = self.db.execute(
                "SELECT store_id FROM v3_worker_bindings WHERE worker_id=?", (worker_id,)
            ).fetchone()
            if binding is None:
                try:
                    self.db.execute(
                        "INSERT INTO v3_worker_bindings VALUES (?,?,?)",
                        (worker_id, store_id, incarnation_id),
                    )
                except sqlite3.IntegrityError as error:
                    raise StoreError("worker storage already has an identity") from error
            elif binding["store_id"] != store_id:
                raise StoreError("worker storage binding changed")
            else:
                self.db.execute(
                    "UPDATE v3_worker_bindings SET incarnation_id=? WHERE worker_id=?",
                    (incarnation_id, worker_id),
                )

    def bind_worker(self, assignment_id, worker_id, incarnation_id):
        """Keep ownership affine, including across worker process replacement."""
        with self.store.transaction():
            binding = self.db.execute(
                "SELECT incarnation_id FROM v3_worker_bindings WHERE worker_id=?", (worker_id,)
            ).fetchone()
            if binding is None or binding["incarnation_id"] != incarnation_id:
                raise StoreError("worker incarnation is stale")
            if self.global_busy(excluding=assignment_id):
                raise StoreError("another assignment may own the execution slot")
            existing = self.db.execute(
                "SELECT worker_id,generation FROM v3_ownership WHERE assignment_id=?", (assignment_id,)
            ).fetchone()
            if existing is not None:
                if existing["worker_id"] != worker_id:
                    raise StoreError("assignment already owns a worker binding")
                return existing["generation"]
            cursor = self.db.execute(
                "INSERT INTO v3_ownership SELECT assignment_id,?,1 FROM v3_assignments WHERE assignment_id=?",
                (worker_id, assignment_id),
            )
            if cursor.rowcount != 1:
                raise StoreError("worker assignment is unknown")
            return 1

    def reserve_worker_operation(self, assignment_id, worker_id, incarnation_id, generation,
                                 operation_id, request_digest, *, tool_turn=None):
        """Return whether dispatch is new, or return the existing durable disposition."""
        with self.store.transaction():
            self._verify_worker_owner(assignment_id, worker_id, incarnation_id, generation)
            if tool_turn is not None and not self.active_worker_tool_turn(assignment_id, *tool_turn):
                raise StoreError("native tool call does not belong to an active durable turn")
            existing = self.db.execute(
                "SELECT request_digest,response FROM v3_worker_operations "
                "WHERE assignment_id=? AND generation=? AND operation_id=?",
                (assignment_id, generation, operation_id),
            ).fetchone()
            if existing is not None:
                if existing["request_digest"] != request_digest:
                    raise StoreError("worker operation identity reused")
                return False, existing["response"]
            self.db.execute(
                "INSERT INTO v3_worker_operations VALUES (?,?,?,?,NULL)",
                (operation_id, assignment_id, generation, request_digest),
            )
            return True, None

    def record_worker_response(self, assignment_id, worker_id, incarnation_id, generation,
                               operation_id, response):
        with self.store.transaction():
            self._verify_worker_owner(assignment_id, worker_id, incarnation_id, generation)
            cursor = self.db.execute(
                "UPDATE v3_worker_operations SET response=? "
                "WHERE assignment_id=? AND generation=? AND operation_id=? AND (response IS NULL OR response=?)",
                (response, assignment_id, generation, operation_id, response),
            )
            if cursor.rowcount != 1:
                raise StoreError("worker operation response conflicts with durable state")

    def active_worker_tool_turn(self, assignment_id, workspace_id, thread_id, turn_id):
        return self.db.execute(
            "SELECT 1 FROM v3_assignments a JOIN v3_sessions s USING(assignment_id) "
            "JOIN v3_turns t ON t.session_id=s.session_id AND t.turn_id=s.turn_id "
            "WHERE a.assignment_id=? AND a.workspace_id=? AND s.thread_id=? AND t.turn_id=? "
            "AND a.state='running' AND a.effect_intent IS NULL AND s.state='running' AND t.state='dispatching'",
            (assignment_id, workspace_id, thread_id, turn_id),
        ).fetchone() is not None

    def worker_tool_receipts(self, assignment_id, workspace_id, thread_id, turn_id):
        rows = self.db.execute(
            "SELECT response FROM v3_worker_operations WHERE assignment_id=? AND response IS NOT NULL LIMIT 4097",
            (assignment_id,),
        ).fetchall()
        if len(rows) > 4096:
            raise StoreError("worker receipt review exceeds limit")
        for row in rows:
            receipt = json.loads(row["response"])
            if (isinstance(receipt, dict) and receipt.get("assignment_id") == assignment_id
                    and receipt.get("workspace_id") == workspace_id and receipt.get("thread_id") == thread_id
                    and receipt.get("turn_id") == turn_id):
                yield receipt

    def _verify_worker_owner(self, assignment_id, worker_id, incarnation_id, generation):
        if self.db.execute(
            "SELECT 1 FROM v3_ownership JOIN v3_worker_bindings USING(worker_id) "
            "WHERE assignment_id=? AND worker_id=? AND incarnation_id=? AND generation=?",
            (assignment_id, worker_id, incarnation_id, generation),
        ).fetchone() is None:
            raise StoreError("worker frame does not match assignment ownership")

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
            "SELECT issue_number,payload,author_id,app_id,node_id, v3_issue_origins.created_at AS issue_created_at "
            "FROM v3_commands LEFT JOIN v3_issue_origins USING(issue_number) "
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
                         author_id=row["author_id"], app_id=row["app_id"],
                         issue_node_id=row["node_id"], issue_created_at=row["issue_created_at"])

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

    def global_busy(self, *, excluding=None):
        """Report whether a V3 execution intent or provider turn may be active."""
        return self.db.execute(
            "SELECT assignment_id FROM ("
            "SELECT assignment_id FROM v3_assignments WHERE effect_intent IS NOT NULL "
            "UNION ALL SELECT assignment_id FROM v3_sessions WHERE state IN ('running','uncertain') "
            "UNION ALL SELECT assignment_id FROM v3_turns JOIN v3_sessions USING(session_id) "
            "WHERE v3_turns.state IN ('dispatching','uncertain')"
            ") WHERE ? IS NULL OR assignment_id<>? LIMIT 1",
            (excluding, excluding),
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
                     expected_intent, role_digest=None):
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
                                thread_id=thread_id, workflow_digest=workflow_digest, role_digest=role_digest)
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
        with self._transaction_if_needed():
            number, command, reason = candidate.issue_number, candidate.command, candidate.reason
            if self.seen(number):
                return False
            cutoff = self.cutover()
            if cutoff is not None and command is not None:
                if candidate.issue_created_at is None:
                    command, reason = None, "unverified_issue_creation"
                elif issue_creation_time(candidate.issue_created_at) <= issue_creation_time(cutoff):
                    command, reason = None, "pre_cutover"
                elif self.db.execute("SELECT 1 FROM v3_issue_origins WHERE node_id=?",
                                     (candidate.issue_node_id,)).fetchone():
                    command, reason = None, "duplicate_issue_identity"
            command_id = command.command_id if command else None
            if command_id and self.db.execute("SELECT 1 FROM v3_commands WHERE command_id=?", (command_id,)).fetchone():
                command, command_id, reason = None, None, "duplicate_command_id"
            self.db.execute("INSERT INTO v3_commands VALUES(?,?,?,?,?,?,?,?,?,?)",
                            (number, self.repository_id, command_id, serialize_command(command) if command else None,
                             reason, candidate.author_id, candidate.app_id, grant_id, grant_revision, _timestamp()))
            if candidate.issue_node_id is not None:
                self.db.execute(
                    "INSERT INTO v3_issue_origins VALUES (?,?,?) ON CONFLICT(node_id) DO NOTHING",
                    (number, candidate.issue_node_id, candidate.issue_created_at),
                )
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

    @staticmethod
    def repository_scope(registration):
        return json.dumps([
            registration.repository_id, registration.canonical_remote, registration.provider_id,
            registration.access_ceiling, str(registration.credential_file) if registration.credential_file else None,
        ], separators=(",", ":"), ensure_ascii=True)

    def bind_assignment_scope(self, assignment_id, registration):
        self.db.execute("INSERT INTO v3_assignment_scopes VALUES (?,?)",
                        (assignment_id, self.repository_scope(registration)))

    def matches_assignment_scope(self, assignment_id, registration):
        if registration is None:
            return False
        row = self.db.execute("SELECT repository_scope FROM v3_assignment_scopes WHERE assignment_id=?",
                              (assignment_id,)).fetchone()
        return row is not None and row["repository_scope"] == self.repository_scope(registration)

    def assignment_record(self, assignment_id):
        return self.db.execute("SELECT * FROM v3_assignments WHERE assignment_id=?", (assignment_id,)).fetchone()

    def assignment_origin(self, assignment_id):
        row = self.db.execute(
            "SELECT c.issue_number FROM v3_commands c JOIN v3_assignments a ON a.command_issue=c.issue_number "
            "WHERE a.assignment_id=? AND c.repository_id=? AND c.command_id=a.assignment_id",
            (assignment_id, self.repository_id),
        ).fetchone()
        return None if row is None else self.command_candidate(row["issue_number"])

    def assignment_sessions(self, assignment_id, *, after="", limit=20):
        if type(limit) is not int or not 1 <= limit <= 20:
            raise ValueError("invalid session page size")
        return self.db.execute(
            "SELECT s.*, q.correlation_id FROM v3_sessions s "
            "LEFT JOIN v3_questions q ON q.session_id=s.session_id AND q.state='pending' "
            "WHERE s.assignment_id=? AND s.session_id>? ORDER BY s.session_id LIMIT ?",
            (assignment_id, after, limit + 1),
        ).fetchall()

    def create_session(self, *, session_id, assignment_id, role, thread_id, workflow_digest, role_digest=None):
        """Persist the complete worker binding before any turn is dispatched."""
        if not re.fullmatch(r"[0-9a-f]{64}", workflow_digest):
            raise ValueError("invalid workflow digest")
        if role_digest is not None and not re.fullmatch(r"[0-9a-f]{64}", role_digest):
            raise ValueError("invalid effective role digest")
        self.db.execute(
            "INSERT INTO v3_sessions VALUES(?,?,?,?,?,?,?)",
            (session_id, assignment_id, role, thread_id, None, "idle", workflow_digest),
        )

        if role_digest is not None:
            self.db.execute("INSERT INTO v3_session_profiles VALUES (?,?)", (session_id, role_digest))

    def session_role_digest(self, assignment_id, thread_id):
        row = self.db.execute(
            "SELECT p.role_digest FROM v3_sessions s JOIN v3_session_profiles p USING(session_id) "
            "WHERE s.assignment_id=? AND s.thread_id=?", (assignment_id, thread_id),
        ).fetchone()
        return None if row is None else row[0]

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


def persisted_repository_scope_matches(path, assignment_id, registration):
    """Check durable tool authority using a read-only connection in the calling thread."""
    if registration is None:
        return False
    try:
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)) as db:
            row = db.execute("SELECT repository_scope FROM v3_assignment_scopes WHERE assignment_id=?",
                             (assignment_id,)).fetchone()
    except sqlite3.Error:
        return False
    return row is not None and row[0] == V3Store.repository_scope(registration)


class WorkerOperationStore:
    """The journal and exclusive lock share the private worker session volume."""

    def __init__(self, directory):
        self.directory = directory
        self.lock = ControllerLock(directory / "session-owner.lock")

    def __enter__(self):
        self.lock.__enter__()
        try:
            self.db = sqlite3.connect(self.directory / "operations.sqlite3", isolation_level=None)
            self.db.execute("PRAGMA synchronous=FULL")
            with _Transaction(self.db):
                self.db.execute(
                    "CREATE TABLE IF NOT EXISTS worker_identity "
                    "(singleton INTEGER PRIMARY KEY CHECK(singleton=1), store_id TEXT NOT NULL)"
                )
                self.db.execute(
                    "CREATE TABLE IF NOT EXISTS assignment_owners "
                    "(assignment_id TEXT PRIMARY KEY, generation INTEGER NOT NULL CHECK(generation > 0))"
                )
                operations = self.db.execute(
                    "SELECT sql FROM sqlite_master WHERE name='operations' AND type='table'"
                ).fetchone()
                if operations is None:
                    self.db.execute(_WORKER_OPERATIONS)
                elif operations[0] == _DRAFT_WORKER_OPERATIONS:
                    _upgrade_operation_key(self.db, "operations", _WORKER_OPERATIONS)
                elif operations[0] != _WORKER_OPERATIONS:
                    raise StoreError("incompatible worker operation schema")
                self.db.execute("INSERT OR IGNORE INTO worker_identity VALUES (1,?)", (secrets.token_hex(32),))
                self.store_id = self.db.execute("SELECT store_id FROM worker_identity WHERE singleton=1").fetchone()[0]
                if not re.fullmatch(r"[0-9a-f]{64}", self.store_id):
                    raise StoreError("incompatible worker storage identity")
        except BaseException:
            if hasattr(self, "db"):
                self.db.close()
            self.lock.__exit__(None, None, None)
            raise
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        try:
            self.db.close()
        finally:
            self.lock.__exit__(exc_type, exc_value, traceback)

    def _verify_generation(self, assignment_id, generation, *, establish):
        row = self.db.execute("SELECT generation FROM assignment_owners WHERE assignment_id=?",
                              (assignment_id,)).fetchone()
        if row is not None:
            if row[0] != generation:
                raise StoreError("worker ownership generation changed")
        elif generation != 1:
            raise StoreError("worker assignment lacks generation evidence")
        elif establish:
            self.db.execute("INSERT INTO assignment_owners VALUES (?,?)", (assignment_id, generation))

    def verify_snapshot_owner(self, assignment_id, generation):
        with _Transaction(self.db):
            self._verify_generation(assignment_id, generation, establish=True)

    def reserve(self, operation_id, assignment_id, generation, request_digest):
        """Persist the operation before invoking the runner."""
        from .limits_v3 import MIB, verify_storage_budget

        verify_storage_budget(self.directory, 4096 * MIB, reserve=2 * MIB)
        with _Transaction(self.db):
            self._verify_generation(assignment_id, generation, establish=True)
            status, response = self.status(operation_id, assignment_id, generation, request_digest)
            if status != "absent":
                return status, response
            self.db.execute("INSERT INTO operations VALUES (?,?,?,?,NULL)",
                            (operation_id, assignment_id, generation, request_digest))
            return "reserved", None

    def status(self, operation_id, assignment_id, generation, request_digest):
        self._verify_generation(assignment_id, generation, establish=False)
        row = self.db.execute(
            "SELECT request_digest,response FROM operations WHERE assignment_id=? AND generation=? AND operation_id=?",
            (assignment_id, generation, operation_id),
        ).fetchone()
        if row is None:
            return "absent", None
        if row[0] != request_digest:
            raise StoreError("worker operation binding changed")
        if row[1] is None:
            return "uncertain", None
        return "completed", row[1]

    def finish(self, operation_id, assignment_id, generation, request_digest, response):
        if not isinstance(response, str):
            raise StoreError("operation response must be serialized")
        with _Transaction(self.db):
            cursor = self.db.execute(
                "UPDATE operations SET response=? WHERE operation_id=? AND assignment_id=? AND generation=? "
                "AND request_digest=? AND (response IS NULL OR response=?)",
                (response, operation_id, assignment_id, generation, request_digest, response),
            )
            if cursor.rowcount != 1:
                raise StoreError("worker operation response conflicts with durable state")
