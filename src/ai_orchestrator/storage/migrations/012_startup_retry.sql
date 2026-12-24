-- Defer references while replacing the parent table; existing identities survive.
PRAGMA defer_foreign_keys=ON;
CREATE TABLE retry_dispatch_reservations (
    id TEXT PRIMARY KEY NOT NULL,
    payload_version INTEGER NOT NULL CHECK (payload_version = 1),
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL REFERENCES coordinators(run_id),
    attempt_id TEXT NOT NULL UNIQUE,
    workspace_id TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL UNIQUE,
    state TEXT NOT NULL CHECK (state IN ('preparing','running','waiting','cancelling','cleanup','released')),
    cleanup_uncertain INTEGER NOT NULL DEFAULT 0 CHECK (cleanup_uncertain IN (0,1)),
    outcome TEXT CHECK (outcome IN ('succeeded','failed','cancelled','interrupted')),
    reason TEXT,
    CHECK (state != 'released' OR cleanup_uncertain = 0),
    FOREIGN KEY (task_id,run_id) REFERENCES tasks(id,run_id)
);
INSERT INTO retry_dispatch_reservations SELECT * FROM dispatch_reservations;
DROP TABLE dispatch_reservations;
ALTER TABLE retry_dispatch_reservations RENAME TO dispatch_reservations;
CREATE INDEX held_dispatches ON dispatch_reservations(run_id,state);
CREATE UNIQUE INDEX one_live_task_dispatch ON dispatch_reservations(task_id)
    WHERE state!='released';
CREATE TABLE startup_retries (
    task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
    run_id TEXT NOT NULL REFERENCES runs(id),
    owner_id TEXT NOT NULL,
    failed_attempt_id TEXT NOT NULL UNIQUE REFERENCES attempts(id),
    dispatch_id TEXT NOT NULL UNIQUE,
    attempt_id TEXT NOT NULL UNIQUE,
    workspace_id TEXT NOT NULL UNIQUE,
    session_id TEXT NOT NULL UNIQUE,
    active_seconds REAL NOT NULL CHECK(active_seconds>=0),
    state TEXT NOT NULL CHECK(state IN ('authorized','consumed','abandoned')),
    authorized_at TEXT NOT NULL,
    consumed_at TEXT
);
