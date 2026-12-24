-- Recovery is an append-only interpretation of original execution evidence.
CREATE TABLE supervisor_instances (
    id TEXT PRIMARY KEY NOT NULL,
    started_at TEXT NOT NULL,
    inventory_completed_at TEXT
);
CREATE TABLE recovery_records (
    id TEXT PRIMARY KEY NOT NULL,
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    resource_kind TEXT NOT NULL,
    resource_id TEXT NOT NULL,
    supervisor_id TEXT NOT NULL REFERENCES supervisor_instances(id),
    previous_owner_id TEXT,
    run_id TEXT,
    task_id TEXT,
    attempt_id TEXT,
    session_id TEXT,
    phase TEXT NOT NULL,
    submission TEXT NOT NULL CHECK(submission IN ('not_submitted','submitted','unknown')),
    cleanup TEXT NOT NULL CHECK(cleanup IN ('confirmed','unresolved','not_applicable')),
    evidence TEXT NOT NULL,
    revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0),
    outcome TEXT CHECK(outcome IN ('preserved','interrupted','unresolved')),
    reason TEXT NOT NULL,
    hold INTEGER NOT NULL CHECK(hold IN (0,1)),
    UNIQUE(resource_kind,resource_id)
);
CREATE TABLE recovery_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    recovery_id TEXT NOT NULL REFERENCES recovery_records(id),
    revision INTEGER NOT NULL,
    supervisor_id TEXT NOT NULL REFERENCES supervisor_instances(id),
    kind TEXT NOT NULL CHECK(kind IN ('intent','decision')),
    outcome TEXT,
    reason TEXT NOT NULL,
    observed_at TEXT NOT NULL,
    UNIQUE(recovery_id,revision)
);
CREATE INDEX recovery_by_run ON recovery_records(run_id,id);
CREATE INDEX recovery_holds ON recovery_records(hold);
