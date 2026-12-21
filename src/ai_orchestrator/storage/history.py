"""Bounded read snapshots shared by IPC inspection and offline presentation."""

import json
from uuid import UUID

from .codec import encode
from .repositories import Store


def inspect_run(store: Store, run_id: UUID) -> dict[str, object]:
    connection = store.db.connection
    # Keep state and the replay high-water mark in the same committed snapshot.
    connection.execute("SAVEPOINT history_snapshot")
    try:
        run = store.runs.get(run_id)
        result: dict[str, object] = {"run": json.loads(encode(run))}
        for table in ("tasks", "attempts", "sessions", "artifacts", "input_requests"):
            result[table] = [
                json.loads(row[0])
                for row in connection.execute(
                    f"SELECT payload FROM {table} WHERE run_id=? ORDER BY id LIMIT 64",
                    (str(run_id),),
                )
            ]
        result["profiles"] = [
            json.loads(encode(store.profiles.get(UUID(row[0]))))
            for row in connection.execute(
                "SELECT DISTINCT profile_id FROM attempts WHERE run_id=? LIMIT 64", (str(run_id),)
            )
        ]
        result["cleanup"] = [
            store.events.list(run_id, after_id=row[0] - 1, limit=1)[0].to_dict()
            for row in connection.execute(
                "SELECT max(id) FROM events WHERE run_id=? AND kind='cleanup_observed' "
                "GROUP BY attempt_id",
                (str(run_id),),
            )
        ]
        result["validation"] = [
            store.events.list(run_id, after_id=row[0] - 1, limit=1)[0].to_dict()
            for row in connection.execute(
                "SELECT id FROM events WHERE run_id=? AND kind IN "
                "('validation_started','validation_finished') ORDER BY id LIMIT 128",
                (str(run_id),),
            )
        ]
        # Table discovery preserves read-only access to unmigrated Phase 2 history.
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='coordinator_requests'"
        ).fetchone():
            result["coordinator_requests"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT id,run_id,task_id,question,claim_owner,claimed_at,resolved,"
                    "created_at,resolved_at "
                    "FROM coordinator_requests WHERE run_id=? ORDER BY created_at LIMIT 64",
                    (str(run_id),),
                )
            ]
            result["handoffs"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT id,task_id,attempt_id,artifact_id,path,size,sha256 "
                    "FROM handoff_snapshots WHERE run_id=? ORDER BY rowid LIMIT 256",
                    (str(run_id),),
                )
            ]
            result["input_gates"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM task_gates WHERE run_id=? ORDER BY task_id LIMIT 64",
                    (str(run_id),),
                )
            ]
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name='integrations'").fetchone():
            for table in ("integrations", "integration_steps", "change_bundles"):
                result[table] = [
                    dict(row)
                    for row in connection.execute(
                        f"SELECT * FROM {table} WHERE run_id=? ORDER BY rowid LIMIT 64",
                        (str(run_id),),
                    )
                ]
            result["unapplied_bundles"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT b.* FROM change_bundles b WHERE b.run_id=? AND NOT EXISTS "
                    "(SELECT 1 FROM integration_steps s WHERE s.attempt_id=b.attempt_id "
                    "AND s.state='applied') ORDER BY b.rowid LIMIT 64",
                    (str(run_id),),
                )
            ]
        result["last_event_id"] = connection.execute(
            "SELECT coalesce(max(id),0) FROM events WHERE run_id=?", (str(run_id),)
        ).fetchone()[0]
        return result
    finally:
        connection.execute("RELEASE SAVEPOINT history_snapshot")
