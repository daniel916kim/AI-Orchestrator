CREATE TABLE run_syntheses (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES planning_runs(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    state TEXT NOT NULL CHECK(state IN ('pending','succeeded','failed','skipped','interrupted')),
    execution_outcome TEXT NOT NULL,
    checkpoint TEXT,
    context TEXT NOT NULL,
    context_digest TEXT NOT NULL,
    artifact_path TEXT,
    artifact_digest TEXT,
    artifact_bytes INTEGER,
    reason TEXT
);
