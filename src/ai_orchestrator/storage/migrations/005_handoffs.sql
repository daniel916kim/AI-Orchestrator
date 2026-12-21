CREATE TABLE handoff_snapshots (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES coordinators(run_id),
    task_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL REFERENCES attempts(id),
    artifact_id TEXT NOT NULL,
    path TEXT NOT NULL,
    size INTEGER NOT NULL CHECK(size >= 0),
    sha256 TEXT NOT NULL,
    storage_path TEXT NOT NULL UNIQUE,
    UNIQUE(task_id,path),
    FOREIGN KEY(task_id,run_id) REFERENCES tasks(id,run_id)
);
CREATE TABLE handoff_deliveries (
    dispatch_id TEXT NOT NULL REFERENCES dispatch_reservations(id),
    snapshot_id TEXT NOT NULL REFERENCES handoff_snapshots(id),
    input_path TEXT NOT NULL,
    PRIMARY KEY(dispatch_id,input_path)
);
CREATE TABLE handoff_failures (
    task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
    reason TEXT NOT NULL
);
CREATE TABLE coordinator_requests (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES coordinators(run_id),
    task_id TEXT NOT NULL UNIQUE,
    question TEXT NOT NULL,
    claim_owner TEXT,
    claimed_at TEXT,
    resolved INTEGER NOT NULL DEFAULT 0 CHECK(resolved IN (0,1)),
    answer_path TEXT,
    created_at TEXT NOT NULL,
    resolved_at TEXT,
    FOREIGN KEY(task_id,run_id) REFERENCES tasks(id,run_id)
);
