-- Once-only combined validation journals execution before any check launch.
CREATE TABLE run_validations (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES coordinators(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    checkpoint TEXT,
    tree TEXT,
    specification_digest TEXT NOT NULL,
    state TEXT NOT NULL CHECK(state IN ('running','succeeded','failed','cancelled','interrupted')),
    reason TEXT
);
CREATE TABLE combined_check_results (
    run_id TEXT NOT NULL REFERENCES run_validations(run_id),
    position INTEGER NOT NULL,
    definition TEXT NOT NULL,
    evidence TEXT NOT NULL,
    PRIMARY KEY(run_id,position)
);
CREATE TABLE run_reports (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES run_validations(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    path TEXT NOT NULL UNIQUE,
    sha256 TEXT NOT NULL,
    aggregate_state TEXT NOT NULL
);
