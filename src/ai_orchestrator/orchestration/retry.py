"""One live-owner retry, authorized durably and never replayed on restart."""

import json
from datetime import datetime
from uuid import UUID, uuid4

from ai_orchestrator.domain.models import Failure
from ai_orchestrator.domain.states import AttemptState, SubmissionState, TaskState
from ai_orchestrator.storage.repositories import Store

from .coordinator import Coordinator, Dispatch


def proven_startup_failure(submission: SubmissionState, failure: Failure | None) -> bool:
    """A narrow allowlist; absence of an acknowledgement is never proof."""
    return bool(
        submission is SubmissionState.NOT_SUBMITTED
        and failure is not None
        and failure.code == "startup_transient"
        and not failure.effects_uncertain
    )


def retry_allowed(
    submission: SubmissionState,
    failure: Failure | None,
    *,
    cleanup_confirmed: bool,
    consumed: bool,
    active_seconds: float | None,
    budget: float,
) -> bool:
    return (
        proven_startup_failure(submission, failure)
        and cleanup_confirmed
        and not consumed
        and active_seconds is not None
        and 0 <= active_seconds < budget
    )


def carried_seconds(store: Store, attempt_id: UUID) -> float:
    row = store.db.connection.execute(
        "SELECT active_seconds FROM startup_retries WHERE attempt_id=? AND state='consumed'",
        (str(attempt_id),),
    ).fetchone()
    return float(row[0]) if row else 0.0


class StartupRetries:
    def __init__(self, coordinator: Coordinator) -> None:
        self.coordinator = coordinator
        self.store = coordinator.store
        self.db = self.store.db

    def authorize(self, dispatch: Dispatch, *, budget: float, at: datetime) -> bool:
        """Commit a single-use decision only after final stopped timing and cleanup."""
        c = self.coordinator
        with c._transaction():
            c._active()
            current = c._dispatch(dispatch.id)
            if current != Dispatch(
                dispatch.id,
                dispatch.run_id,
                dispatch.task_id,
                dispatch.attempt_id,
                dispatch.workspace_id,
                dispatch.session_id,
                "released",
            ):
                return False
            attempt = self.store.attempts.get(dispatch.attempt_id)
            timing = self.db.connection.execute(
                "SELECT payload FROM events WHERE attempt_id=? "
                "AND kind='execution_timing_observed' ORDER BY id DESC LIMIT 1",
                (str(dispatch.attempt_id),),
            ).fetchone()
            cleanup = self.db.connection.execute(
                "SELECT payload FROM events WHERE attempt_id=? AND kind='cleanup_observed' "
                "ORDER BY id DESC LIMIT 1",
                (str(dispatch.attempt_id),),
            ).fetchone()
            elapsed = None
            if timing:
                data = json.loads(timing[0])
                if data["stopped"]:
                    elapsed = float(data["active_seconds"])
            clean = json.loads(cleanup[0]) if cleanup else {}
            used = (
                self.db.connection.execute(
                    "SELECT 1 FROM startup_retries WHERE task_id=?", (str(dispatch.task_id),)
                ).fetchone()
                is not None
            )
            if (
                attempt.state is not AttemptState.FAILED
                or attempt.result is None
                or self.store.tasks.get(dispatch.task_id).state is not TaskState.RUNNING
                or c._capacity().cleanup_hold
                or not retry_allowed(
                    attempt.submission,
                    attempt.result.failure,
                    cleanup_confirmed=bool(clean) and all(clean.values()),
                    consumed=used,
                    active_seconds=elapsed,
                    budget=budget,
                )
            ):
                c._event("startup_retry_denied", str(dispatch.attempt_id), at, dispatch.task_id)
                return False
            self.db.connection.execute(
                "INSERT INTO startup_retries VALUES (?,?,?,?,?,?,?,?,?,'authorized',?,NULL)",
                (
                    str(dispatch.task_id),
                    str(dispatch.run_id),
                    str(c.owner_id),
                    str(dispatch.attempt_id),
                    *(str(uuid4()) for _ in range(4)),
                    elapsed,
                    at.isoformat(),
                ),
            )
            c._event("startup_retry_authorized", str(dispatch.attempt_id), at, dispatch.task_id)
            return True

    def consume(self, task_id: UUID, *, at: datetime) -> Dispatch | None:
        """Recheck fences/capacity after backoff and consume before preparation/launch."""
        c = self.coordinator
        with c._transaction():
            c._active()
            row = self.db.connection.execute(
                "SELECT * FROM startup_retries WHERE task_id=? AND owner_id=? AND run_id=? "
                "AND state='authorized'",
                (str(task_id), str(c.owner_id), str(c.run_id)),
            ).fetchone()
            if row is None:
                return None
            capacity = c._capacity()
            if (
                capacity.cleanup_hold
                or capacity.occupied_sessions >= capacity.sessions
                or capacity.occupied_preparations >= capacity.preparation_workers
                or self.store.tasks.get(task_id).state is not TaskState.RUNNING
            ):
                self.db.connection.execute(
                    "UPDATE startup_retries SET state='abandoned' WHERE task_id=?", (str(task_id),)
                )
                c._event("startup_retry_abandoned", "Capacity or lifecycle changed", at, task_id)
                return None
            dispatch = Dispatch(
                UUID(row["dispatch_id"]),
                c.run_id,
                task_id,
                UUID(row["attempt_id"]),
                UUID(row["workspace_id"]),
                UUID(row["session_id"]),
                "preparing",
            )
            self.db.connection.execute(
                "UPDATE startup_retries SET state='consumed',consumed_at=? WHERE task_id=? "
                "AND state='authorized'",
                (at.isoformat(), str(task_id)),
            )
            self.db.connection.execute(
                "INSERT INTO dispatch_reservations(id,payload_version,run_id,task_id,"
                "attempt_id,workspace_id,session_id,state) VALUES (?,1,?,?,?,?,?,'preparing')",
                tuple(
                    str(x)
                    for x in (
                        dispatch.id,
                        c.run_id,
                        task_id,
                        dispatch.attempt_id,
                        dispatch.workspace_id,
                        dispatch.session_id,
                    )
                ),
            )
            self.db.connection.execute(
                "INSERT INTO coordinator_work(id,run_id,dispatch_id,kind) "
                "VALUES (?,?,?,'preparation')",
                tuple(map(str, (dispatch.id, c.run_id, dispatch.id))),
            )
            c._event("startup_retry_consumed", str(dispatch.attempt_id), at, task_id)
            return dispatch
