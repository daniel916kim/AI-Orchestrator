-- Reservations fence launch before any filesystem/process work. No automatic retries.
CREATE TABLE coordinators (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES run_submissions(run_id),
    payload_version INTEGER NOT NULL CHECK (payload_version = 1),
    owner_id TEXT NOT NULL,
    cancelled INTEGER NOT NULL DEFAULT 0 CHECK (cancelled IN (0,1)),
    ownership_lost INTEGER NOT NULL DEFAULT 0 CHECK (ownership_lost IN (0,1)),
    preparation_limit INTEGER NOT NULL CHECK (preparation_limit > 0),
    validation_limit INTEGER NOT NULL CHECK (validation_limit > 0),
    git_limit INTEGER NOT NULL CHECK (git_limit > 0)
);
CREATE TABLE task_gates (
    task_id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES coordinators(run_id),
    handoffs_ready INTEGER NOT NULL CHECK (handoffs_ready IN (0,1)),
    clarification_resolved INTEGER NOT NULL CHECK (clarification_resolved IN (0,1)),
    reason TEXT,
    FOREIGN KEY (task_id,run_id) REFERENCES tasks(id,run_id)
);
CREATE TABLE dispatch_reservations (
    id TEXT PRIMARY KEY NOT NULL,
    payload_version INTEGER NOT NULL CHECK (payload_version = 1),
    task_id TEXT NOT NULL UNIQUE,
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
CREATE TABLE coordinator_work (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES coordinators(run_id),
    dispatch_id TEXT REFERENCES dispatch_reservations(id),
    kind TEXT NOT NULL CHECK (kind IN ('preparation','validation','git')),
    released INTEGER NOT NULL DEFAULT 0 CHECK (released IN (0,1)),
    cleanup_uncertain INTEGER NOT NULL DEFAULT 0 CHECK (cleanup_uncertain IN (0,1)),
    CHECK (released = 0 OR cleanup_uncertain = 0)
);
CREATE UNIQUE INDEX one_dispatch_work ON coordinator_work(dispatch_id,kind)
    WHERE dispatch_id IS NOT NULL;
CREATE INDEX held_dispatches ON dispatch_reservations(run_id,state);
CREATE INDEX held_coordinator_work ON coordinator_work(run_id,kind,released);
