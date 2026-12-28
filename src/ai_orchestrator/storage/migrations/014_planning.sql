ALTER TABLE tasks ADD COLUMN role TEXT NOT NULL DEFAULT 'worker'
    CHECK(role IN ('worker','planner','synthesis'));
CREATE TABLE planning_runs (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES runs(id),
    request_id TEXT UNIQUE NOT NULL REFERENCES start_requests(id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    envelope TEXT NOT NULL,
    envelope_digest TEXT NOT NULL,
    repository TEXT NOT NULL,
    base_commit TEXT NOT NULL,
    source_dirty INTEGER NOT NULL CHECK(source_dirty IN (0,1)),
    phase TEXT NOT NULL CHECK(phase IN ('planning','proposal_review','worker_execution',
        'integration_validation','synthesis','complete','rejected','cancelled','interrupted')),
    revision INTEGER NOT NULL DEFAULT 0 CHECK(revision>=0),
    accepted_proposal_id TEXT,
    accepted_graph_digest TEXT
);
CREATE TABLE role_executions (
    task_id TEXT PRIMARY KEY NOT NULL REFERENCES tasks(id),
    run_id TEXT NOT NULL REFERENCES planning_runs(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    role TEXT NOT NULL CHECK(role IN ('planner','synthesis')),
    selection TEXT NOT NULL,
    active_seconds REAL NOT NULL CHECK(active_seconds>0),
    provenance TEXT NOT NULL,
    UNIQUE(run_id,role),
    FOREIGN KEY(task_id,run_id) REFERENCES tasks(id,run_id)
);
CREATE TABLE planning_operations (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES planning_runs(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    kind TEXT NOT NULL CHECK(kind IN ('role_preparation','proposal_capture','validation',
        'acceptance','synthesis_capture')),
    state TEXT NOT NULL CHECK(state IN ('intent','completed','failed')),
    evidence TEXT NOT NULL
);
CREATE TABLE plan_proposals (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT UNIQUE NOT NULL REFERENCES planning_runs(run_id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    operation_id TEXT UNIQUE NOT NULL REFERENCES planning_operations(id),
    artifact_path TEXT NOT NULL UNIQUE,
    artifact_digest TEXT NOT NULL,
    artifact_bytes INTEGER NOT NULL CHECK(artifact_bytes>0 AND artifact_bytes<=131072),
    revision INTEGER NOT NULL CHECK(revision>=0),
    validation TEXT,
    graph TEXT,
    graph_digest TEXT,
    selections TEXT,
    decision TEXT CHECK(decision IN ('accepted','rejected')),
    decision_evidence TEXT
);
CREATE INDEX planning_operations_by_run ON planning_operations(run_id,state);
-- Worker keys never select an internal role task, even when the strings coincide.
CREATE TRIGGER submitted_worker_role BEFORE INSERT ON submitted_tasks
WHEN (SELECT role FROM tasks WHERE id=NEW.task_id) != 'worker'
BEGIN SELECT RAISE(ABORT,'only worker tasks belong to submitted graphs'); END;
CREATE TRIGGER internal_role_identity BEFORE INSERT ON role_executions
WHEN (SELECT role FROM tasks WHERE id=NEW.task_id) != NEW.role
BEGIN SELECT RAISE(ABORT,'role identity mismatch'); END;
-- Ownership starts at goal admission, before a worker graph exists.
CREATE TABLE planning_coordinators (
    run_id TEXT PRIMARY KEY NOT NULL REFERENCES runs(id),
    payload_version INTEGER NOT NULL CHECK(payload_version=1),
    owner_id TEXT NOT NULL,
    cancelled INTEGER NOT NULL DEFAULT 0 CHECK(cancelled IN (0,1)),
    ownership_lost INTEGER NOT NULL DEFAULT 0 CHECK(ownership_lost IN (0,1)),
    preparation_limit INTEGER NOT NULL CHECK(preparation_limit>0),
    validation_limit INTEGER NOT NULL CHECK(validation_limit>0),
    git_limit INTEGER NOT NULL CHECK(git_limit>0)
);
INSERT INTO planning_coordinators SELECT * FROM coordinators;
DROP TABLE coordinators;
ALTER TABLE planning_coordinators RENAME TO coordinators;
