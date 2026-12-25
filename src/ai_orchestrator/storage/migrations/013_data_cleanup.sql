-- Content deletion supplements history; original results remain immutable.
CREATE TABLE data_cleanup (
    run_id TEXT NOT NULL REFERENCES runs(id),
    resource_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('intent','deleted')),
    plan TEXT NOT NULL,
    requested_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now')),
    completed_at TEXT,
    PRIMARY KEY(run_id,resource_id)
);
