"""Read-only accounting from durable client usage and elapsed checkpoints."""

import json
from uuid import UUID

from ai_orchestrator.domain.models import Usage

from .repositories import Store


def usage_summary(store: Store, run_id: UUID, *, role: str | None = None) -> dict[str, object]:
    """Sum each known counter once per attempt, retaining missing coverage."""
    condition = "run_id=?"
    params: tuple[str, ...] = (str(run_id),)
    if role is not None:
        condition += " AND task_id IN (SELECT id FROM tasks WHERE role=?)"
        params += (role,)
    count = store.db.connection.execute(
        f"SELECT count(*) FROM attempts WHERE {condition}", params
    ).fetchone()[0]
    fields = {}
    for name in Usage.__dataclass_fields__:
        row = store.db.connection.execute(
            "SELECT sum(json_extract(payload,?)),count(json_extract(payload,?)) "
            f"FROM attempts WHERE {condition}",
            (f"$.record.result.usage.{name}", f"$.record.result.usage.{name}", *params),
        ).fetchone()
        fields[name] = {
            "known_total": row[0],
            "known_attempts": row[1],
            "missing_attempts": count - row[1],
            "complete": count > 0 and row[1] == count,
        }
    return {"source": "client_reported", "attempts": count, "counters": fields, "cost": None}


def elapsed_checkpoint(store: Store, attempt_id: str, *, owner_lost: bool) -> dict[str, object]:
    row = store.db.connection.execute(
        "SELECT id,payload FROM events WHERE attempt_id=? AND kind='execution_timing_observed' "
        "AND source='engine' ORDER BY id DESC LIMIT 1",
        (attempt_id,),
    ).fetchone()
    timing = json.loads(row["payload"]) if row else {}
    validation_gap = (
        store.db.connection.execute(
            "SELECT 1 FROM events WHERE attempt_id=? "
            "AND kind='validation_started' AND id>? LIMIT 1",
            (attempt_id, row["id"] if row else 0),
        ).fetchone()
        is not None
    )
    return {
        "last_confirmed_active_seconds": timing.get("active_seconds"),
        "checkpoint_event_id": row["id"] if row else None,
        "stopped": timing.get("stopped", False),
        "unmeasured_interval": owner_lost and (not timing.get("stopped", False) or validation_gap),
    }
