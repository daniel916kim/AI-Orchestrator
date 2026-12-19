CREATE TABLE schema_migrations (
    version INTEGER PRIMARY KEY,
    applied_at TEXT NOT NULL
);
CREATE TABLE runs (
    id TEXT PRIMARY KEY NOT NULL,
    state TEXT NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE client_profiles (
    id TEXT PRIMARY KEY NOT NULL,
    payload TEXT NOT NULL
);
CREATE TABLE tasks (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL REFERENCES runs(id),
    state TEXT NOT NULL,
    parent_id TEXT,
    payload TEXT NOT NULL,
    UNIQUE (id, run_id),
    FOREIGN KEY (parent_id, run_id) REFERENCES tasks(id, run_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE task_dependencies (
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    dependency_id TEXT NOT NULL,
    position INTEGER NOT NULL CHECK (position >= 0),
    PRIMARY KEY (task_id, dependency_id),
    UNIQUE (task_id, position),
    CHECK (task_id != dependency_id),
    FOREIGN KEY (task_id, run_id) REFERENCES tasks(id, run_id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (dependency_id, run_id) REFERENCES tasks(id, run_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE attempts (
    id TEXT PRIMARY KEY NOT NULL,
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    profile_id TEXT NOT NULL REFERENCES client_profiles(id),
    workspace_id TEXT NOT NULL,
    state TEXT NOT NULL,
    pending_input_id TEXT,
    payload TEXT NOT NULL,
    UNIQUE (id, task_id, run_id),
    FOREIGN KEY (task_id, run_id) REFERENCES tasks(id, run_id),
    FOREIGN KEY (workspace_id, id) REFERENCES workspaces(id, attempt_id) DEFERRABLE INITIALLY DEFERRED,
    FOREIGN KEY (pending_input_id, id) REFERENCES input_requests(id, attempt_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE workspaces (
    id TEXT PRIMARY KEY NOT NULL,
    attempt_id TEXT NOT NULL UNIQUE,
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    path TEXT NOT NULL UNIQUE,
    payload TEXT NOT NULL,
    UNIQUE (id, attempt_id),
    FOREIGN KEY (attempt_id, task_id, run_id) REFERENCES attempts(id, task_id, run_id) DEFERRABLE INITIALLY DEFERRED
);
CREATE TABLE sessions (
    id TEXT PRIMARY KEY NOT NULL,
    attempt_id TEXT NOT NULL UNIQUE,
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    state TEXT NOT NULL,
    payload TEXT NOT NULL,
    UNIQUE (id, attempt_id),
    FOREIGN KEY (attempt_id, task_id, run_id) REFERENCES attempts(id, task_id, run_id)
);
CREATE TABLE artifacts (
    id TEXT PRIMARY KEY NOT NULL,
    attempt_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    path TEXT NOT NULL,
    verified INTEGER NOT NULL CHECK (verified IN (0, 1)),
    payload TEXT NOT NULL,
    UNIQUE (attempt_id, path),
    FOREIGN KEY (attempt_id, task_id, run_id) REFERENCES attempts(id, task_id, run_id)
);
CREATE TABLE input_requests (
    id TEXT PRIMARY KEY NOT NULL,
    attempt_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    run_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'responded', 'declined', 'cancelled')),
    input_owner_id TEXT,
    payload TEXT NOT NULL,
    UNIQUE (id, attempt_id),
    FOREIGN KEY (attempt_id, task_id, run_id) REFERENCES attempts(id, task_id, run_id)
);
CREATE UNIQUE INDEX one_pending_input ON input_requests(attempt_id) WHERE status = 'pending';
CREATE TABLE events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    run_id TEXT NOT NULL REFERENCES runs(id),
    task_id TEXT,
    attempt_id TEXT,
    session_id TEXT,
    observed_at TEXT NOT NULL,
    source TEXT NOT NULL,
    kind TEXT NOT NULL,
    payload TEXT NOT NULL,
    CHECK (attempt_id IS NULL OR task_id IS NOT NULL),
    CHECK (session_id IS NULL OR attempt_id IS NOT NULL),
    FOREIGN KEY (task_id, run_id) REFERENCES tasks(id, run_id),
    FOREIGN KEY (attempt_id, task_id, run_id) REFERENCES attempts(id, task_id, run_id),
    FOREIGN KEY (session_id, attempt_id) REFERENCES sessions(id, attempt_id)
);
CREATE INDEX tasks_by_run_state ON tasks(run_id, state);
CREATE INDEX dependencies_by_dependency ON task_dependencies(dependency_id);
CREATE INDEX attempts_by_task ON attempts(task_id);
CREATE INDEX sessions_by_attempt ON sessions(attempt_id);
CREATE INDEX artifacts_by_run ON artifacts(run_id);
CREATE INDEX inputs_by_run_status ON input_requests(run_id, status);
CREATE INDEX events_by_run ON events(run_id, id);
CREATE INDEX events_by_attempt ON events(attempt_id, id);
