-- Widen the specification envelope without rewriting prior migrations.
CREATE TABLE run_submissions_next (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES runs(id),
    request_id TEXT NOT NULL UNIQUE REFERENCES start_requests(id),
    payload_version INTEGER NOT NULL CHECK (payload_version = 1),
    specification_version INTEGER NOT NULL CHECK (specification_version IN (1, 2, 3)),
    digest TEXT NOT NULL,
    specification TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    source_dirty INTEGER NOT NULL CHECK (source_dirty IN (0, 1))
);
INSERT INTO run_submissions_next SELECT * FROM run_submissions;
DROP TABLE run_submissions;
ALTER TABLE run_submissions_next RENAME TO run_submissions;
CREATE TABLE client_selections (
    task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
    payload_version INTEGER NOT NULL CHECK (payload_version = 1),
    evidence TEXT NOT NULL
);
