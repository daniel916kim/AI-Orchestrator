CREATE TABLE change_bundles (
    attempt_id TEXT PRIMARY KEY NOT NULL REFERENCES attempts(id),
    run_id TEXT NOT NULL REFERENCES coordinators(run_id),
    manifest_path TEXT NOT NULL UNIQUE,
    manifest_sha256 TEXT NOT NULL,
    base_commit TEXT NOT NULL
);
CREATE TABLE integrations (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES coordinators(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    workspace_path TEXT NOT NULL UNIQUE,
    branch TEXT NOT NULL UNIQUE,
    base_commit TEXT NOT NULL,
    checkpoint TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN
        ('preparing','running','succeeded','partial','conflicted','failed','cancelled','interrupted')),
    partial INTEGER NOT NULL CHECK(partial IN (0,1)),
    reason TEXT
);
CREATE TABLE integration_steps (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES integrations(run_id),
    position INTEGER NOT NULL,
    attempt_id TEXT NOT NULL REFERENCES change_bundles(attempt_id),
    bundle_sha256 TEXT NOT NULL,
    previous_checkpoint TEXT NOT NULL,
    resulting_commit TEXT,
    state TEXT NOT NULL CHECK(state IN ('intent','applied','conflicted','failed','cancelled','interrupted')),
    evidence_path TEXT,
    UNIQUE(run_id,position),
    UNIQUE(run_id,attempt_id)
);
