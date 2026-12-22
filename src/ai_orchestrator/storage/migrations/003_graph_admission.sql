-- Admission is durable before any attempt, workspace, or session is allocated.
CREATE TABLE run_submissions (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES runs(id),
    request_id TEXT NOT NULL UNIQUE REFERENCES start_requests(id),
    payload_version INTEGER NOT NULL CHECK (payload_version = 1),
    specification_version INTEGER NOT NULL CHECK (specification_version IN (1, 2)),
    digest TEXT NOT NULL,
    specification TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    source_dirty INTEGER NOT NULL CHECK (source_dirty IN (0, 1))
);
CREATE TABLE submitted_tasks (
    task_id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES run_submissions(run_id),
    task_key TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    topological_position INTEGER NOT NULL CHECK (topological_position >= 0),
    specification TEXT NOT NULL,
    UNIQUE (run_id, task_key),
    UNIQUE (run_id, position),
    UNIQUE (run_id, topological_position),
    FOREIGN KEY (task_id, run_id) REFERENCES tasks(id, run_id)
);
