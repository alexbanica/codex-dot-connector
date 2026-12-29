"""Additive session ledger. The caller groups decisions, transitions and events."""

from dataclasses import replace
import re
import json
import time
from uuid import uuid4

from ..domain.lifecycle import PendingEvent
from ..domain.sessions import Candidate, Snapshot, Work
from .protocol_v2 import parse_command, serialize_command, serialize_event
from .records import claimed_job
from .store import Store, StoreError, _timestamp


_TABLES = {
    "v2_commands": """
        issue_number INTEGER PRIMARY KEY, repository_id INTEGER NOT NULL,
        command_id TEXT UNIQUE, session_id TEXT, payload TEXT, reason TEXT, created_at TEXT NOT NULL""",
    "v2_sessions": """
        session_id TEXT PRIMARY KEY, state TEXT NOT NULL, thread_id TEXT UNIQUE, turn_id TEXT,
        command_id TEXT, summary TEXT, correlation_id TEXT UNIQUE, question TEXT, blocker TEXT,
        evidence_codes TEXT NOT NULL, reservation TEXT""",
    "v2_work": """
        issue_number INTEGER PRIMARY KEY REFERENCES v2_commands(issue_number),
        phase TEXT NOT NULL, boundary TEXT, turn_id TEXT, since REAL NOT NULL, progress_at REAL NOT NULL""",
    "v2_outbox": """
        event_id TEXT PRIMARY KEY, issue_number INTEGER NOT NULL REFERENCES v2_commands(issue_number),
        sequence INTEGER NOT NULL, body TEXT NOT NULL, created_at TEXT NOT NULL, delivered_at TEXT,
        UNIQUE(issue_number,sequence)""",
    "v2_cleared_probes": "job_id TEXT PRIMARY KEY REFERENCES jobs(job_id)",
}
_WORK = "SELECT w.*, c.payload FROM v2_work w JOIN v2_commands c USING(issue_number)"
_PHASES = {"accepted", "creating", "bound", "dispatching", "running", "interrupting", "risk", "done"}


def _work(row):
    if row["phase"] not in _PHASES:
        raise StoreError("invalid session work phase")
    return Work(row["issue_number"], parse_command(row["payload"]), row["phase"],
                row["boundary"], row["turn_id"], row["since"], row["progress_at"])


class SessionStore:
    def __init__(self, store: Store, repository_id: int):
        self.store = store
        self.db = store.connection
        self.repository_id = repository_id
        if self.db.in_transaction:
            self._migrate()
        else:
            with self.transaction():
                self._migrate()

    def _migrate(self):
        # The marker lives in the original meta table, so losing all V2 tables
        # cannot accidentally turn an upgrade into a fresh initialization.
        marker = self.db.execute("SELECT value FROM meta WHERE key='sessions'").fetchone()
        expected = {name: f"CREATE TABLE {name} ({columns})" for name, columns in _TABLES.items()}
        present = dict(self.db.execute(
            "SELECT name,sql FROM sqlite_master WHERE type='table' AND name GLOB 'v2_*'"
        ))
        version = f"1/{self.repository_id}"
        if marker is not None or present:
            if marker is None or marker[0] != version or present != expected:
                raise StoreError("incompatible session ledger")
            if self.db.execute("PRAGMA foreign_key_check").fetchone():
                raise StoreError("invalid session ledger reference")
            return
        for ddl in expected.values():
            self.db.execute(ddl)
        self.db.execute("INSERT INTO meta(key,value) VALUES('sessions',?)", (version,))

    def transaction(self):
        return self.store.transaction()

    def seen(self, number):
        return self.db.execute(
            "SELECT 1 FROM v2_commands WHERE issue_number=? UNION ALL "
            "SELECT 1 FROM jobs WHERE repository_id=? AND issue_number=?", (number, self.repository_id, number)
        ).fetchone() is not None

    def claim(self, candidate: Candidate) -> bool:
        number, cmd, reason = candidate.issue_number, candidate.command, candidate.reason
        if self.seen(number):
            return False
        command_id = cmd.command_id if cmd else None
        if cmd and self.db.execute("SELECT 1 FROM v2_commands WHERE command_id=?", (command_id,)).fetchone():
            reason = "duplicate_command_id"
            command_id = None
        self.db.execute(
            "INSERT INTO v2_commands VALUES(?,?,?,?,?,?,?)",
            (number, self.repository_id, command_id, cmd.session_id if cmd else None,
             serialize_command(cmd) if cmd else None,
             reason, _timestamp()),
        )
        if reason:
            self.emit(number, "rejected", reason_code=reason)
            return False
        self.db.execute(
            "INSERT INTO v2_work(issue_number,phase,since,progress_at) VALUES(?,'accepted',?,0)",
            (number, time.time()),
        )
        return True

    def emit(self, number, state, **fields):
        payload = self.db.execute(
            "SELECT payload FROM v2_commands WHERE issue_number=?", (number,)
        ).fetchone()[0]
        if payload:
            cmd = parse_command(payload)
            fields["command_id"] = cmd.command_id
            for key in ("session_id", "correlation_id"):
                value = getattr(cmd, key)
                if value:
                    fields.setdefault(key, value)
        sequence = self.db.execute(
            "SELECT COALESCE(MAX(sequence),0)+1 FROM v2_outbox WHERE issue_number=?", (number,)
        ).fetchone()[0]
        event_id, now = str(uuid4()), _timestamp()
        body = serialize_event(event_id=event_id, timestamp=now, sequence=sequence, state=state, **fields)
        self.db.execute("INSERT INTO v2_outbox VALUES(?,?,?,?,?,NULL)", (event_id, number, sequence, body, now))

    def echoes_instruction(self, session_id: str, text: str) -> bool:
        # Only dispatched commands from this conversation are relevant.
        rows = self.db.execute(
            "SELECT c.payload FROM v2_commands c JOIN v2_work w USING(issue_number) "
            "WHERE c.session_id=? AND w.turn_id IS NOT NULL", (session_id,)
        )
        for row in rows:
            prompt = parse_command(row[0]).instruction
            if prompt and re.search(r"(?<!\w)" + re.escape(prompt.strip()) + r"(?!\w)", text, re.IGNORECASE):
                return True
        return False

    def pending_events(self):
        return [PendingEvent(row["event_id"], row["issue_number"], row["body"])
                for row in self.db.execute("SELECT * FROM v2_outbox WHERE delivered_at IS NULL ORDER BY rowid")]

    def mark_delivered(self, event_id):
        self.db.execute("UPDATE v2_outbox SET delivered_at=? WHERE event_id=?", (_timestamp(), event_id))

    def work(self, number):
        row = self.db.execute(_WORK + " WHERE issue_number=?", (number,)).fetchone()
        return _work(row) if row else None

    def unfinished(self):
        return [_work(row) for row in self.db.execute(_WORK + " WHERE phase!='done' ORDER BY w.rowid")]

    def update(self, number, **changes):
        current = self.work(number)
        if current.phase == "done" or (current.phase == "risk" and changes != {"phase": "done"}):
            raise StoreError("terminal work cannot be mutated")
        if changes.keys() - {"phase", "boundary", "turn_id", "since", "progress_at"}:
            raise ValueError("invalid work field")
        work = replace(current, **changes)
        if work.phase not in _PHASES or (current.turn_id and work.turn_id != current.turn_id):
            raise ValueError("invalid work transition")
        self.db.execute(
            "UPDATE v2_work SET phase=?,boundary=?,turn_id=?,since=?,progress_at=? WHERE issue_number=?",
            (work.phase, work.boundary, work.turn_id, work.since, work.progress_at, number),
        )

    def snapshot(self, session_id):
        row = self.db.execute("SELECT * FROM v2_sessions WHERE session_id=?", (session_id,)).fetchone()
        if not row:
            return None
        values = dict(row)
        values.pop("reservation")
        values["evidence_codes"] = tuple(json.loads(values["evidence_codes"]))
        return Snapshot(**values)

    def save(self, snapshot: Snapshot, reservation=None):
        previous = self.snapshot(snapshot.session_id)
        if previous and previous.thread_id and previous.thread_id != snapshot.thread_id:
            raise StoreError("session thread cannot be replaced")
        if reservation and reservation[1] != snapshot.correlation_id:
            raise StoreError("reservation does not match request")
        self.db.execute("""
            INSERT INTO v2_sessions VALUES(?,?,?,?,?,?,?,?,?,?,?)
            ON CONFLICT(session_id) DO UPDATE SET
                state=excluded.state, thread_id=excluded.thread_id, turn_id=excluded.turn_id,
                command_id=excluded.command_id, summary=excluded.summary, correlation_id=excluded.correlation_id,
                question=excluded.question, blocker=excluded.blocker, evidence_codes=excluded.evidence_codes,
                reservation=excluded.reservation
            """, (snapshot.session_id, snapshot.state, snapshot.thread_id, snapshot.turn_id,
                  snapshot.command_id, snapshot.summary, snapshot.correlation_id, snapshot.question,
                  snapshot.blocker, json.dumps(snapshot.evidence_codes), reservation[0] if reservation else None))

    def reservation(self, session_id):
        row = self.db.execute(
            "SELECT reservation,correlation_id FROM v2_sessions WHERE session_id=? AND reservation IS NOT NULL",
            (session_id,),
        ).fetchone()
        return tuple(row) if row else None

    def page(self, after=None):
        rows = self.db.execute(
            "SELECT session_id,state,thread_id,turn_id FROM v2_sessions "
            "WHERE session_id>? ORDER BY session_id LIMIT 21", (after or "",)
        ).fetchall()
        page = [{k: row[k] for k in row.keys() if row[k] is not None} for row in rows[:20]]
        return page, (page[-1]["session_id"] if len(rows) > 20 else None)

    def v1_risks(self):
        return [claimed_job(row) for row in self.db.execute(
            "SELECT * FROM jobs WHERE state='indeterminate' AND dispatch_intent=1 "
            "AND job_id NOT IN (SELECT job_id FROM v2_cleared_probes)"
        )]

    def clear_v1_risk(self, job_id):
        self.db.execute("INSERT INTO v2_cleared_probes VALUES(?)", (job_id,))
