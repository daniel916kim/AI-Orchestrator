CREATE TABLE start_requests (
    id TEXT PRIMARY KEY NOT NULL,
    digest TEXT NOT NULL,
    response TEXT,
    created_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ','now'))
);
