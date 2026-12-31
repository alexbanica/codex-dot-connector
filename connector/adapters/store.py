"""Durable SQLite ledger and exclusive local ownership for one connector."""

from __future__ import annotations

import fcntl
import json
import os
import sqlite3
import time
from pathlib import Path
from ..domain.lifecycle import JobClaim, PendingEvent
from .records import claimed_job


class StoreError(RuntimeError):
    pass


class Store:
    def __init__(self, path: Path):
        self.path = Path(path).absolute()
        if not self.path.is_file():
            raise StoreError("ledger is not initialized")
        try:
            self.connection = sqlite3.connect(self.path.as_uri() + "?mode=rw", uri=True, timeout=10, isolation_level=None)
            self.connection.execute("PRAGMA synchronous=FULL")
            self.connection.execute("PRAGMA foreign_keys=ON")
            self.connection.row_factory = sqlite3.Row
            result = self.connection.execute("PRAGMA integrity_check").fetchone()[0]
            if result != "ok":
                raise StoreError("ledger integrity check failed")
            version = self.connection.execute("PRAGMA user_version").fetchone()[0]
            if version != 1:
                raise StoreError("ledger schema version is unsupported")
        except (sqlite3.DatabaseError, OSError) as error:
            raise StoreError("ledger is corrupt or unreadable") from error

    @classmethod
    def initialize(cls, path: Path) -> None:
        path = Path(path)
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            descriptor = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError as error:
            raise StoreError("refusing to overwrite an existing ledger") from error
        os.close(descriptor)
        try:
            connection = sqlite3.connect(path)
        except (sqlite3.DatabaseError, OSError) as error:
            raise StoreError("could not initialize ledger") from error
        try:
            connection.executescript(
                """
                PRAGMA journal_mode=WAL;
                PRAGMA synchronous=FULL;
                CREATE TABLE jobs (
                    job_id TEXT PRIMARY KEY,
                    repository_id INTEGER NOT NULL,
                    issue_number INTEGER NOT NULL,
                    state TEXT NOT NULL,
                    reason TEXT,
                    thread_id TEXT,
                    turn_id TEXT,
                    dispatch_intent INTEGER NOT NULL DEFAULT 0,
                    result_code TEXT,
                    evidence_code TEXT,
                    created_at TEXT NOT NULL,
                    updated_at TEXT NOT NULL,
                    UNIQUE(repository_id, issue_number)
                );
                CREATE TABLE outbox (
                    event_id TEXT PRIMARY KEY,
                    job_id TEXT NOT NULL REFERENCES jobs(job_id),
                    issue_number INTEGER NOT NULL,
                    body TEXT NOT NULL,
                    created_at TEXT NOT NULL,
                    delivered_at TEXT
                );
                CREATE TABLE meta (key TEXT PRIMARY KEY, value TEXT NOT NULL);
                PRAGMA user_version=1;
                """
            )
        except sqlite3.DatabaseError as error:
            raise StoreError("could not initialize ledger") from error
        finally:
            connection.close()

    def close(self) -> None:
        self.connection.close()

    def transaction(self):
        return _Transaction(self.connection)

    def get_job(self, job_id: str) -> JobClaim | None:
        row = self.connection.execute("SELECT * FROM jobs WHERE job_id=?", (job_id,)).fetchone()
        return None if row is None else claimed_job(row)

    def get_issue_job(self, repository_id: int, issue_number: int) -> JobClaim | None:
        row = self.connection.execute(
            "SELECT * FROM jobs WHERE repository_id=? AND issue_number=?", (repository_id, issue_number)
        ).fetchone()
        return None if row is None else claimed_job(row)

    def insert_job(self, job_id: str, repository_id: int, issue_number: int, state: str,
                   reason: str | None = None) -> bool:
        now = _timestamp()
        try:
            self.connection.execute(
                "INSERT INTO jobs(job_id,repository_id,issue_number,state,reason,created_at,updated_at) "
                "VALUES(?,?,?,?,?,?,?)", (job_id, repository_id, issue_number, state, reason, now, now)
            )
            return True
        except sqlite3.IntegrityError:
            return False

    def set_state(self, job_id: str, state: str, *, reason: str | None = None,
                  result_code: str | None = None, evidence_code: str | None = None) -> None:
        self.connection.execute(
            "UPDATE jobs SET state=?,reason=?,result_code=?,evidence_code=?,updated_at=? "
            "WHERE job_id=? AND state NOT IN ('succeeded','failed','rejected','indeterminate')",
            (state, reason, result_code, evidence_code, _timestamp(), job_id),
        )

    def set_thread(self, job_id: str, thread_id: str) -> None:
        self.connection.execute("UPDATE jobs SET thread_id=?,updated_at=? WHERE job_id=?",
                                (thread_id, _timestamp(), job_id))

    def begin_dispatch(self, job_id: str) -> None:
        self.connection.execute("UPDATE jobs SET dispatch_intent=1,updated_at=? WHERE job_id=?",
                                (_timestamp(), job_id))

    def set_turn(self, job_id: str, turn_id: str) -> None:
        self.connection.execute("UPDATE jobs SET turn_id=?,updated_at=? WHERE job_id=?",
                                (turn_id, _timestamp(), job_id))

    def enqueue(self, event_id: str, job_id: str, issue_number: int, body: str) -> None:
        self.connection.execute(
            "INSERT OR IGNORE INTO outbox(event_id,job_id,issue_number,body,created_at) VALUES(?,?,?,?,?)",
            (event_id, job_id, issue_number, body, _timestamp()),
        )

    def pending_events(self) -> list[PendingEvent]:
        return [PendingEvent(row["event_id"], row["issue_number"], row["body"]) for row in self.connection.execute(
            "SELECT * FROM outbox WHERE delivered_at IS NULL ORDER BY rowid"
        )]

    def mark_delivered(self, event_id: str) -> None:
        self.connection.execute("UPDATE outbox SET delivered_at=? WHERE event_id=?",
                                (_timestamp(), event_id))

    def bind_configuration(self, config):
        # Once V2 has durable state, disabling it would strand commands or risk.
        tables = self.connection.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='v2_work'").fetchone()
        if tables and not getattr(config, "v2_enabled", False):
            active = self.connection.execute(
                "SELECT 1 FROM v2_work WHERE phase NOT IN ('done') LIMIT 1").fetchone()
            pending = self.connection.execute(
                "SELECT 1 FROM v2_outbox WHERE delivered_at IS NULL LIMIT 1").fetchone()
            if active or pending:
                raise StoreError("V2 cannot be disabled while work or events remain unresolved")
        identity = {
            "owner": config.owner,
            "repository": config.repository,
            "repository_id": config.repository_id,
            "reporter_user_id": config.reporter_user_id,
            "heartbeat_issue": config.heartbeat_issue,
            "allowed_user_ids": sorted(config.allowed_user_ids),
            "allowed_app_ids": sorted(config.allowed_app_ids or []),
        }
        value = json.dumps(identity, sort_keys=True, separators=(",", ":"))
        row = self.connection.execute("SELECT value FROM meta WHERE key='configuration'").fetchone()
        enabled = getattr(config, "v2_enabled", False)
        with self.transaction():
            if row is None:
                self.connection.execute("INSERT INTO meta(key,value) VALUES('configuration',?)", (value,))
            elif row[0] != value:
                # A legacy separate reporter can have author-only V1 admission.
                # Preserve that exact binding while adding mandatory V2 App IDs.
                legacy = json.dumps(identity | {"allowed_app_ids": []}, sort_keys=True, separators=(",", ":"))
                if not enabled or config.shares_reporter_identity or row[0] != legacy:
                    raise StoreError("connector identity configuration differs from initialized ledger")
            if enabled:
                from .session_store import SessionStore
                sessions = SessionStore(self, config.repository_id)
                binding = self.connection.execute("SELECT value FROM meta WHERE key='v2_configuration'").fetchone()
                if not tables and binding is None:
                    self.connection.execute("INSERT INTO meta VALUES('v2_configuration',?)", (value,))
                elif binding is None or binding[0] != value:
                    raise StoreError("session identity configuration differs from initialized ledger")
                return sessions

    def probe_configuration(self, config):
        """Use exactly the original V1 author/App policy after session opt-in."""
        from dataclasses import replace
        row = self.connection.execute("SELECT value FROM meta WHERE key='configuration'").fetchone()
        apps = frozenset(json.loads(row[0])["allowed_app_ids"]) or None
        return replace(config, v2_enabled=False, allowed_app_ids=apps)

    def jobs_needing_reconciliation(self) -> list[JobClaim]:
        return [claimed_job(row) for row in self.connection.execute(
            "SELECT * FROM jobs WHERE state IN ('accepted','running')"
        )]


class _Transaction:
    def __init__(self, connection: sqlite3.Connection):
        self.connection = connection

    def __enter__(self):
        self.connection.execute("BEGIN IMMEDIATE")
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.connection.execute("ROLLBACK" if exc_type else "COMMIT")
        return False


class ControllerLock:
    def __init__(self, path: Path):
        self.path = Path(path).absolute()
        self.handle = None

    def __enter__(self):
        self.path.parent.mkdir(parents=True, exist_ok=True)
        self.handle = self.path.open("a+")
        try:
            fcntl.flock(self.handle.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as error:
            self.handle.close()
            raise StoreError("another controller owns this state directory") from error
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        fcntl.flock(self.handle.fileno(), fcntl.LOCK_UN)
        self.handle.close()


def _timestamp() -> str:
    return time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
