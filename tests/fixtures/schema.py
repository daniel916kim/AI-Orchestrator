"""Remove later planning objects when reconstructing historical migration boundaries."""

PLANNING_DOWNGRADE = (
    "DROP TABLE run_syntheses; DELETE FROM schema_migrations WHERE version=15; "
    "DROP TRIGGER submitted_worker_role; DROP TRIGGER internal_role_identity; "
    "DROP TABLE plan_proposals; DROP TABLE planning_operations; "
    "DROP TABLE role_executions; DROP TABLE planning_runs; "
    "ALTER TABLE tasks DROP COLUMN role; "
)
