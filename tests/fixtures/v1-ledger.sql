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
