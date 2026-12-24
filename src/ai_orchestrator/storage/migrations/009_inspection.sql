CREATE TABLE inspection_requests (
    id TEXT PRIMARY KEY NOT NULL,
    run_id TEXT NOT NULL,
    task_id TEXT NOT NULL,
    attempt_id TEXT NOT NULL,
    session_id TEXT NOT NULL,
    reason TEXT NOT NULL,
    evidence_cursor INTEGER NOT NULL CHECK (evidence_cursor >= 0),
    status TEXT NOT NULL CHECK (status IN ('pending','resolved','closed')),
    owner_id TEXT,
    decision TEXT,
    decision_owner_id TEXT,
    inspected_cursor INTEGER,
    FOREIGN KEY (attempt_id, task_id, run_id) REFERENCES attempts(id, task_id, run_id),
    FOREIGN KEY (session_id, attempt_id) REFERENCES sessions(id, attempt_id)
);
CREATE UNIQUE INDEX one_pending_inspection ON inspection_requests(attempt_id) WHERE status='pending';
CREATE TABLE input_deliveries (
    request_id TEXT PRIMARY KEY NOT NULL,
    session_id TEXT NOT NULL REFERENCES sessions(id),
    owner_id TEXT NOT NULL,
    state TEXT NOT NULL CHECK (state IN ('started','uncertain','acknowledged'))
);
