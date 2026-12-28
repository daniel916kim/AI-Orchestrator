"""Durable graph decisions and bounded work reservations; no Git, PTY or async I/O.

Each call owns a short transaction. Only newly committed reservations are returned
for preparation. Existing reservations are evidence, never a replayable launch queue.
The caller must retain its live owner identity; a replacement owner is refused.
"""

import json
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Literal
from uuid import UUID, uuid4

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    CleanupObserved,
    Diagnostic,
    EventScope,
    EventSource,
    Observation,
)
from ai_orchestrator.domain.models import Attempt
from ai_orchestrator.domain.planning import RunPhase
from ai_orchestrator.domain.states import RunState, TaskState
from ai_orchestrator.storage.planning import PlanningRepository
from ai_orchestrator.storage.recovery import require_live_request, unresolved_resource
from ai_orchestrator.storage.repositories import Store

from .scheduler import (
    Aggregate,
    Capacity,
    Schedule,
    StageOutcome,
    TaskSnapshot,
    aggregate,
    schedule,
)


class OwnershipError(RuntimeError):
    """Saved execution ownership cannot authorize replacement work."""


@dataclass(frozen=True, slots=True)
class Dispatch:
    id: UUID
    run_id: UUID
    task_id: UUID
    attempt_id: UUID
    workspace_id: UUID
    session_id: UUID
    state: str


class Coordinator:
    def __init__(self, store: Store, run_id: UUID, owner_id: UUID) -> None:
        v.identifier(run_id, "run id")
        v.identifier(owner_id, "coordinator owner")
        self.store = store
        self.db = store.db
        self.run_id = run_id
        self.owner_id = owner_id

    @contextmanager
    def _transaction(self) -> Iterator[None]:
        if self.db.connection.in_transaction:
            raise ValueError("coordinator mutations require their own committed transaction")
        with self.db.transaction():
            yield

    def _event(self, code: str, message: str, at: datetime, task_id: UUID | None = None) -> None:
        self.store.events.append(
            Observation(
                EventScope(self.run_id, task_id), Diagnostic(code, message), at, EventSource.ENGINE
            )
        )

    def _owned(self) -> None:
        row = self.db.connection.execute(
            "SELECT owner_id,ownership_lost FROM coordinators WHERE run_id=?", (str(self.run_id),)
        ).fetchone()
        if row is None or row["owner_id"] != str(self.owner_id) or row["ownership_lost"]:
            raise OwnershipError(
                "coordinator ownership requires reconciliation; launch replay forbidden"
            )

    def initialize(
        self,
        *,
        at: datetime,
        preparation_limit: int = 2,
        validation_limit: int = 1,
        git_limit: int = 1,
    ) -> None:
        for limit in (preparation_limit, validation_limit, git_limit):
            v.integer(limit, "worker limit", minimum=1)
        with self.db.transaction():
            row = self.db.connection.execute(
                "SELECT * FROM coordinators WHERE run_id=?", (str(self.run_id),)
            ).fetchone()
            if row is not None:
                self._owned()
                if (row["preparation_limit"], row["validation_limit"], row["git_limit"]) != (
                    preparation_limit,
                    validation_limit,
                    git_limit,
                ):
                    raise ValueError("coordinator limits cannot change")
                return
            self.db.connection.execute(
                "INSERT INTO coordinators(run_id,payload_version,owner_id,preparation_limit,"
                "validation_limit,git_limit) VALUES (?,1,?,?,?,?)",
                (
                    str(self.run_id),
                    str(self.owner_id),
                    preparation_limit,
                    validation_limit,
                    git_limit,
                ),
            )
            for task in self.db.connection.execute(
                "SELECT task_id,specification FROM submitted_tasks WHERE run_id=?",
                (str(self.run_id),),
            ).fetchall():
                spec = json.loads(task["specification"])
                self.db.connection.execute(
                    "INSERT INTO task_gates VALUES (?,?,?,?,NULL)",
                    (task["task_id"], str(self.run_id), int(not spec.get("artifact_inputs")), 1),
                )
            self._event("coordinator_initialized", "Graph coordinator ownership recorded", at)

    def _capacity(self) -> Capacity:
        recovery_available = bool(
            self.db.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='recovery_records'"
            ).fetchone()
        )
        row = self.db.connection.execute(
            "SELECT * FROM coordinators WHERE run_id=?", (str(self.run_id),)
        ).fetchone()
        if row is None:
            raise OwnershipError("coordinator is not initialized")
        counts = {
            item["kind"]: item["n"]
            for item in self.db.connection.execute(
                "SELECT kind,count(*) n FROM coordinator_work WHERE released=0 AND "
                + unresolved_resource(
                    "coordinator_work", "coordinator_work.id", available=recovery_available
                )
                + " GROUP BY kind"
            )
        }
        occupied = self.db.connection.execute(
            "SELECT count(*) FROM dispatch_reservations WHERE state!='released' AND "
            + unresolved_resource(
                "dispatch_reservations", "dispatch_reservations.id", available=recovery_available
            )
        ).fetchone()[0]
        hold = any(
            self.db.connection.execute(
                f"SELECT 1 FROM {table} WHERE {condition} AND "
                + unresolved_resource(table, f"{table}.{key}", available=recovery_available)
                + " LIMIT 1"
            ).fetchone()
            is not None
            for table, key, condition in (
                ("dispatch_reservations", "id", "cleanup_uncertain=1"),
                ("coordinator_work", "id", "cleanup_uncertain=1"),
                ("integrations", "run_id", "state='interrupted'"),
                ("run_validations", "run_id", "state='interrupted'"),
                ("coordinators", "run_id", "ownership_lost=1"),
            )
        )
        # Preserve the Phase 2 global cleanup fence, including evidence from runs
        # outside this graph. Running owned graph sessions already consume slots.
        for cleanup in self.db.connection.execute(
            "SELECT id,run_id,attempt_id FROM events WHERE kind='cleanup_observed' "
            "AND id IN (SELECT max(id) FROM events WHERE kind='cleanup_observed' "
            "GROUP BY attempt_id) AND "
            + unresolved_resource("attempts", "events.attempt_id", available=recovery_available)
        ).fetchall():
            event = self.store.events.list(
                UUID(cleanup["run_id"]),
                after_id=cleanup["id"] - 1,
                attempt_id=UUID(cleanup["attempt_id"]),
                limit=1,
            )[0]
            if not isinstance(event.payload, CleanupObserved) or not event.payload.confirmed:
                hold = True
        if self.db.connection.execute(
            "SELECT 1 FROM sessions s WHERE s.state!='created' AND NOT EXISTS "
            "(SELECT 1 FROM dispatch_reservations d WHERE d.attempt_id=s.attempt_id "
            "AND d.state!='released') AND (s.state IN ('starting','running') OR NOT EXISTS "
            "(SELECT 1 FROM events e WHERE e.attempt_id=s.attempt_id "
            "AND e.kind='cleanup_observed')) AND "
            + unresolved_resource("sessions", "s.id", available=recovery_available)
            + " LIMIT 1"
        ).fetchone():
            hold = True
        return Capacity(
            self.store.runs.get(self.run_id).limits.max_sessions,
            occupied,
            row["preparation_limit"],
            counts.get("preparation", 0),
            row["validation_limit"],
            counts.get("validation", 0),
            row["git_limit"],
            counts.get("git", 0),
            hold,
        )

    def _tasks(self) -> tuple[TaskSnapshot, ...]:
        result = []
        for row in self.db.connection.execute(
            "SELECT s.task_id,g.handoffs_ready,g.clarification_resolved,d.id dispatch_id,"
            "d.attempt_id,d.state dispatch_state FROM submitted_tasks s "
            "JOIN task_gates g ON g.task_id=s.task_id "
            "LEFT JOIN dispatch_reservations d ON d.rowid=(SELECT max(latest.rowid) "
            "FROM dispatch_reservations latest WHERE latest.task_id=s.task_id) "
            "WHERE s.run_id=? ORDER BY s.topological_position",
            (str(self.run_id),),
        ).fetchall():
            attempt: Attempt | None = None
            if row["attempt_id"] is not None:
                try:
                    attempt = self.store.attempts.get(UUID(row["attempt_id"]))
                except KeyError:
                    pass
            result.append(
                TaskSnapshot(
                    self.store.tasks.get(UUID(row["task_id"])),
                    attempt,
                    row["dispatch_state"] == "released",
                    bool(row["handoffs_ready"]),
                    bool(row["clarification_resolved"]),
                    row["dispatch_id"] is not None,
                )
            )
        return tuple(result)

    def inspect(self) -> tuple[Schedule, Aggregate, Capacity]:
        """Read a consistent snapshot, including after ownership loss."""
        with self.db.transaction():
            row = self.db.connection.execute(
                "SELECT cancelled,ownership_lost FROM coordinators WHERE run_id=?",
                (str(self.run_id),),
            ).fetchone()
            if row is None:
                raise OwnershipError("coordinator is not initialized")
            tasks, capacity = self._tasks(), self._capacity()
            planning = (
                self.db.connection.execute(
                    "SELECT phase FROM planning_runs WHERE run_id=?", (str(self.run_id),)
                ).fetchone()
                if self.db.connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='planning_runs'"
                ).fetchone()
                else None
            )
            synthesis = (
                self.db.connection.execute(
                    "SELECT state FROM run_syntheses WHERE run_id=?", (str(self.run_id),)
                ).fetchone()
                if self.db.connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='run_syntheses'"
                ).fetchone()
                else None
            )
            if planning and (
                planning["phase"] in {"planning", "proposal_review"}
                or (
                    planning["phase"] == "synthesis"
                    and (synthesis is None or synthesis["state"] == "pending")
                )
            ):
                if not row["cancelled"] and not row["ownership_lost"]:
                    return (
                        Schedule((), (), (), ()),
                        Aggregate(RunState.RUNNING, planning["phase"]),
                        capacity,
                    )

            if (
                planning
                and not tasks
                and planning["phase"] in {"rejected", "cancelled", "interrupted"}
            ):
                if capacity.cleanup_hold or any(
                    (
                        capacity.occupied_sessions,
                        capacity.occupied_preparations,
                        capacity.occupied_validations,
                        capacity.occupied_git,
                    )
                ):
                    outcome = Aggregate(RunState.RUNNING, "ownership_unresolved")
                else:
                    state = self.store.runs.get(self.run_id).state
                    if state in {RunState.PENDING, RunState.RUNNING}:
                        state = (
                            RunState.CANCELLED
                            if planning["phase"] in {"cancelled", "rejected"}
                            else RunState.INTERRUPTED
                        )
                    outcome = Aggregate(state, planning["phase"])
                return Schedule((), (), (), ()), outcome, capacity

            if (
                planning
                and planning["phase"] == "synthesis"
                and synthesis
                and self.db.connection.execute(
                    "SELECT 1 FROM planning_operations WHERE run_id=? AND state='intent'",
                    (str(self.run_id),),
                ).fetchone()
            ):
                return (
                    Schedule((), (), (), ()),
                    Aggregate(
                        RunState.RUNNING, "ownership_unresolved", ("planning_operation_unresolved",)
                    ),
                    capacity,
                )

            cancelled = bool(row["cancelled"])
            integrated = self.db.connection.execute(
                "SELECT state FROM integrations WHERE run_id=?", (str(self.run_id),)
            ).fetchone()
            integration = StageOutcome.PENDING
            if integrated is not None:
                state = integrated[0]
                integration = (
                    StageOutcome.FAILED
                    if state in ("failed", "conflicted", "partial")
                    else StageOutcome.RUNNING
                    if state in ("preparing", "running")
                    else StageOutcome(state)
                )
            validation = self.db.connection.execute(
                "SELECT state FROM run_validations WHERE run_id=?", (str(self.run_id),)
            ).fetchone()
            outcome = aggregate(
                tasks,
                capacity,
                cancelled=cancelled,
                ownership_lost=bool(row["ownership_lost"]),
                integration=integration,
                combined_checks=StageOutcome(validation[0]) if validation else StageOutcome.PENDING,
            )
            if (
                synthesis
                and synthesis["state"] in {"failed", "skipped"}
                and outcome.state is RunState.SUCCEEDED
            ):
                outcome = Aggregate(
                    RunState.FAILED, "synthesis_incomplete", ("requested_synthesis_failed",)
                )
            return schedule(tasks, capacity, cancelled=cancelled), outcome, capacity

    def _active(self) -> None:
        try:
            require_live_request(self.db, "coordinators", str(self.run_id))
        except ValueError as error:
            raise OwnershipError("interrupted coordinator cannot resume") from error
        from ai_orchestrator.storage.recovery import RecoveryRepository

        if RecoveryRepository(self.db).has_holds():
            raise OwnershipError("durable recovery holds block coordinator execution")
        self._owned()
        if self.db.connection.execute(
            "SELECT cancelled FROM coordinators WHERE run_id=?", (str(self.run_id),)
        ).fetchone()[0]:
            raise ValueError("run cancellation fences new work")
        if self.store.runs.get(self.run_id).state not in (RunState.PENDING, RunState.RUNNING):
            raise ValueError("terminal run cannot allocate work")

    def reserve_ready(self, *, at: datetime) -> tuple[Dispatch, ...]:
        """Serialize readiness and slot allocation. Repeated calls never replay a reservation."""
        with self._transaction():
            self._owned()
            if self.db.connection.execute(
                "SELECT cancelled FROM coordinators WHERE run_id=?", (str(self.run_id),)
            ).fetchone()[0]:
                return ()
            self._active()
            planning = self.db.connection.execute(
                "SELECT phase FROM planning_runs WHERE run_id=?", (str(self.run_id),)
            ).fetchone()
            if planning and planning["phase"] != RunPhase.WORKER_EXECUTION.value:
                return ()
            plan, _, _ = self.inspect()
            for blocked in plan.blocked:
                task = self.store.tasks.get(blocked.task_id)
                self.store.tasks.transition(task, TaskState.BLOCKED, at=at)
                self.db.connection.execute(
                    "UPDATE task_gates SET reason=? WHERE task_id=?",
                    (blocked.reason, str(task.id)),
                )
                self._event("dependency_blocked", blocked.reason, at, task.id)
            for task_id in plan.ready:
                task = self.store.tasks.get(task_id)
                if task.state is TaskState.PENDING:
                    self.store.tasks.transition(task, TaskState.READY, at=at)
            dispatches = []
            for task_id in plan.dispatch:
                task = self.store.tasks.get(task_id)
                dispatch = Dispatch(
                    uuid4(), self.run_id, task_id, uuid4(), uuid4(), uuid4(), "preparing"
                )
                self.db.connection.execute(
                    "INSERT INTO dispatch_reservations(id,payload_version,run_id,task_id,"
                    "attempt_id,workspace_id,session_id,state) VALUES (?,1,?,?,?,?,?,'preparing')",
                    tuple(
                        map(
                            str,
                            (
                                dispatch.id,
                                self.run_id,
                                task_id,
                                dispatch.attempt_id,
                                dispatch.workspace_id,
                                dispatch.session_id,
                            ),
                        )
                    ),
                )
                self.db.connection.execute(
                    "INSERT INTO coordinator_work(id,run_id,dispatch_id,kind) "
                    "VALUES (?,?,?,'preparation')",
                    tuple(map(str, (dispatch.id, self.run_id, dispatch.id))),
                )
                self.store.tasks.transition(task, TaskState.RUNNING, at=at)
                self._event("dispatch_reserved", str(dispatch.id), at, task_id)
                dispatches.append(dispatch)
            run = self.store.runs.get(self.run_id)
            if run.state is RunState.PENDING:
                self.store.runs.transition(run, RunState.RUNNING, at=at)
            return tuple(dispatches)

    def reserve_role(self, task_id: UUID, *, at: datetime) -> Dispatch | None:
        """Reserve an authorized internal role through the ordinary capacity ledger."""
        with self._transaction():
            self._active()
            row = self.db.connection.execute(
                "SELECT r.role,p.phase FROM role_executions r JOIN planning_runs p "
                "ON p.run_id=r.run_id WHERE r.task_id=? AND r.run_id=?",
                (str(task_id), str(self.run_id)),
            ).fetchone()
            if row is None or row["phase"] != (
                "planning" if row["role"] == "planner" else "synthesis"
            ):
                raise ValueError("role is outside its authorized phase")
            task = self.store.tasks.get(task_id)
            if task.state is not TaskState.PENDING:
                raise ValueError("role has already been reserved")
            capacity = self._capacity()
            if (
                capacity.cleanup_hold
                or capacity.occupied_sessions >= capacity.sessions
                or capacity.occupied_preparations >= capacity.preparation_workers
            ):
                return None
            dispatch = Dispatch(
                uuid4(), self.run_id, task_id, uuid4(), uuid4(), uuid4(), "preparing"
            )
            self.db.connection.execute(
                "INSERT INTO dispatch_reservations(id,payload_version,run_id,task_id,"
                "attempt_id,workspace_id,session_id,state) VALUES (?,1,?,?,?,?,?,'preparing')",
                tuple(
                    map(
                        str,
                        (
                            dispatch.id,
                            self.run_id,
                            task_id,
                            dispatch.attempt_id,
                            dispatch.workspace_id,
                            dispatch.session_id,
                        ),
                    )
                ),
            )
            self.db.connection.execute(
                "INSERT INTO coordinator_work(id,run_id,dispatch_id,kind) "
                "VALUES (?,?,?,'preparation')",
                tuple(map(str, (dispatch.id, self.run_id, dispatch.id))),
            )
            task = self.store.tasks.transition(task, TaskState.READY, at=at)
            self.store.tasks.transition(task, TaskState.RUNNING, at=at)
            run = self.store.runs.get(self.run_id)
            if run.state is RunState.PENDING:
                self.store.runs.transition(run, RunState.RUNNING, at=at)
            self._event("role_reserved", row["role"], at, task_id)
            return dispatch

    def set_gates(
        self,
        task_id: UUID,
        *,
        handoffs_ready: bool,
        clarification_resolved: bool,
        at: datetime,
    ) -> None:
        """Trusted coordinator evidence hook used by handoff and clarification routing."""
        v.boolean(handoffs_ready, "handoffs ready")
        v.boolean(clarification_resolved, "clarification resolved")
        with self._transaction():
            self._active()
            task = self.store.tasks.get(task_id)
            if task.run_id != self.run_id or task.state not in (TaskState.PENDING, TaskState.READY):
                raise ValueError("only undispatched tasks can change input gates")
            self.db.connection.execute(
                "UPDATE task_gates SET handoffs_ready=?,clarification_resolved=? WHERE task_id=?",
                (int(handoffs_ready), int(clarification_resolved), str(task_id)),
            )
            self._event(
                "dispatch_gates_changed", "Dispatch input availability updated", at, task_id
            )

    def _dispatch(self, dispatch_id: UUID) -> Dispatch:
        row = self.db.connection.execute(
            "SELECT * FROM dispatch_reservations WHERE id=? AND run_id=?",
            (str(dispatch_id), str(self.run_id)),
        ).fetchone()
        if row is None:
            raise KeyError("dispatch not found in run")
        return Dispatch(
            UUID(row["id"]),
            UUID(row["run_id"]),
            UUID(row["task_id"]),
            UUID(row["attempt_id"]),
            UUID(row["workspace_id"]),
            UUID(row["session_id"]),
            row["state"],
        )

    def prepared(self, dispatch_id: UUID, *, at: datetime) -> None:
        with self._transaction():
            self._owned()
            dispatch = self._dispatch(dispatch_id)
            if dispatch.state != "preparing":
                raise ValueError("stale preparation callback")
            self._active()
            if self._capacity().cleanup_hold:
                raise OwnershipError("cleanup uncertainty forbids a prepared client launch")
            self.db.connection.execute(
                "UPDATE coordinator_work SET released=1 WHERE id=?", (str(dispatch_id),)
            )
            self.db.connection.execute(
                "UPDATE dispatch_reservations SET state='running' WHERE id=?", (str(dispatch_id),)
            )
            self._event("dispatch_prepared", str(dispatch_id), at, dispatch.task_id)

    def observe_session(
        self,
        dispatch_id: UUID,
        state: Literal["waiting", "running", "cleanup"],
        *,
        at: datetime,
    ) -> None:
        """Waiting retains the slot. ActiveClock independently handles confirmed waits."""
        with self._transaction():
            self._owned()
            dispatch = self._dispatch(dispatch_id)
            allowed = {"running": {"waiting", "cleanup"}, "waiting": {"running", "cleanup"}}
            if state not in allowed.get(dispatch.state, set()):
                raise ValueError("stale session callback")
            if state != "cleanup":
                self._active()
            self.db.connection.execute(
                "UPDATE dispatch_reservations SET state=? WHERE id=?", (state, str(dispatch_id))
            )
            self._event("dispatch_" + state, str(dispatch_id), at, dispatch.task_id)

    def finish(
        self,
        dispatch_id: UUID,
        *,
        cleanup_confirmed: bool,
        at: datetime,
        failure: Literal["failed", "cancelled", "interrupted"] | None = None,
        reason: str = "execution_finished",
    ) -> None:
        """Record preparation/execution cleanup; validation alone accepts successful tasks.

        An uncertain outcome holds the slot and all fresh launches. A later verified
        cleanup may release it; neither call authorizes a replacement attempt.
        """
        v.boolean(cleanup_confirmed, "cleanup confirmed")
        v.text(reason, "dispatch outcome reason")
        if failure not in (None, "failed", "cancelled", "interrupted"):
            raise ValueError("unsupported dispatch failure")
        with self._transaction():
            self._owned()
            dispatch = self._dispatch(dispatch_id)
            if dispatch.state == "released":
                return
            task = self.store.tasks.get(dispatch.task_id)
            cancelled = bool(
                self.db.connection.execute(
                    "SELECT cancelled FROM coordinators WHERE run_id=?", (str(self.run_id),)
                ).fetchone()[0]
            )
            if cancelled and task.state in (
                TaskState.RUNNING,
                TaskState.WAITING_FOR_INPUT,
                TaskState.WAITING_FOR_INSPECTION,
            ):
                failure = "cancelled"
            if failure is not None and task.state in (
                TaskState.RUNNING,
                TaskState.WAITING_FOR_INPUT,
                TaskState.WAITING_FOR_INSPECTION,
            ):
                self.store.tasks.transition(task, TaskState(failure), at=at)
            self.db.connection.execute(
                "UPDATE dispatch_reservations SET state=?,cleanup_uncertain=?,"
                "outcome=coalesce(?,outcome),"
                "reason=? WHERE id=?",
                (
                    "released" if cleanup_confirmed else "cleanup",
                    int(not cleanup_confirmed),
                    failure,
                    reason,
                    str(dispatch_id),
                ),
            )
            self.db.connection.execute(
                "UPDATE coordinator_work SET released=CASE WHEN released=1 THEN 1 ELSE ? END,"
                "cleanup_uncertain=CASE WHEN released=1 THEN 0 ELSE ? END WHERE id=?",
                (int(cleanup_confirmed), int(not cleanup_confirmed), str(dispatch_id)),
            )
            self._event(
                "dispatch_cleanup_confirmed" if cleanup_confirmed else "dispatch_cleanup_uncertain",
                reason,
                at,
                dispatch.task_id,
            )

    def reserve_work(
        self,
        kind: Literal["validation", "git"],
        *,
        at: datetime,
        dispatch_id: UUID | None = None,
    ) -> UUID | None:
        if kind not in ("validation", "git"):
            raise ValueError("unsupported worker kind")
        with self._transaction():
            self._active()
            capacity = self._capacity()
            if capacity.cleanup_hold:
                return None
            used, limit = (
                (capacity.occupied_validations, capacity.validation_workers)
                if kind == "validation"
                else (capacity.occupied_git, capacity.git_workers)
            )
            if dispatch_id is not None:
                self._dispatch(dispatch_id)
                if self.db.connection.execute(
                    "SELECT 1 FROM coordinator_work WHERE dispatch_id=? AND kind=?",
                    (str(dispatch_id), kind),
                ).fetchone():
                    return None
            if used >= limit:
                return None
            work_id = uuid4()
            self.db.connection.execute(
                "INSERT INTO coordinator_work(id,run_id,dispatch_id,kind) VALUES (?,?,?,?)",
                (
                    str(work_id),
                    str(self.run_id),
                    None if dispatch_id is None else str(dispatch_id),
                    kind,
                ),
            )
            self._event("worker_reserved", kind + ":" + str(work_id), at)
            return work_id

    def finish_work(self, work_id: UUID, *, cleanup_confirmed: bool, at: datetime) -> None:
        v.boolean(cleanup_confirmed, "cleanup confirmed")
        with self._transaction():
            self._owned()
            row = self.db.connection.execute(
                "SELECT * FROM coordinator_work WHERE id=? AND run_id=?",
                (str(work_id), str(self.run_id)),
            ).fetchone()
            if row is None or row["kind"] == "preparation":
                raise ValueError("unknown work; preparation cleanup belongs to dispatch")
            if row["released"]:
                return
            self.db.connection.execute(
                "UPDATE coordinator_work SET released=?,cleanup_uncertain=? WHERE id=?",
                (int(cleanup_confirmed), int(not cleanup_confirmed), str(work_id)),
            )
            self._event(
                "worker_cleanup_confirmed" if cleanup_confirmed else "worker_cleanup_uncertain",
                str(work_id),
                at,
            )

    def cancel(self, *, at: datetime) -> tuple[Dispatch, ...]:
        """Fence first; return owned slots to cancel, not a cleanup acknowledgement."""
        with self._transaction():
            self._owned()
            if self.store.runs.get(self.run_id).state not in (RunState.PENDING, RunState.RUNNING):
                return ()
            self.db.connection.execute(
                "UPDATE coordinators SET cancelled=1 WHERE run_id=?", (str(self.run_id),)
            )
            planning = self.db.connection.execute(
                "SELECT phase FROM planning_runs WHERE run_id=?", (str(self.run_id),)
            ).fetchone()
            if planning:
                PlanningRepository(self.db).close(self.run_id, RunPhase.CANCELLED)
                self.db.connection.execute(
                    "UPDATE run_syntheses SET state='skipped',reason='run_cancelled' "
                    "WHERE run_id=? AND state='pending'",
                    (str(self.run_id),),
                )
            task_records = [item.task for item in self._tasks()]
            task_records.extend(
                self.store.tasks.get(UUID(row["id"]))
                for row in self.db.connection.execute(
                    "SELECT id FROM tasks WHERE run_id=? AND role!='worker'", (str(self.run_id),)
                ).fetchall()
            )
            for task in task_records:
                if task.state in (
                    TaskState.PENDING,
                    TaskState.READY,
                    TaskState.BLOCKED,
                    TaskState.RUNNING,
                    TaskState.WAITING_FOR_INPUT,
                    TaskState.WAITING_FOR_INSPECTION,
                ):
                    self.store.tasks.transition(task, TaskState.CANCELLED, at=at)
            self.db.connection.execute(
                "UPDATE dispatch_reservations SET state='cancelling' "
                "WHERE run_id=? AND state NOT IN ('released','cleanup')",
                (str(self.run_id),),
            )
            self._event(
                "graph_cancel_requested", "Dispatch fenced; owned work cancellation requested", at
            )
            # Without a worker graph no pool will publish an outcome and free the run slot.
            capacity = self._capacity()
            if (
                planning
                and planning["phase"] in {"planning", "proposal_review"}
                and not (
                    capacity.cleanup_hold
                    or capacity.occupied_sessions
                    or capacity.occupied_preparations
                    or capacity.occupied_validations
                    or capacity.occupied_git
                )
            ):
                self.store.runs.transition(
                    self.store.runs.get(self.run_id), RunState.CANCELLED, at=at
                )
            return tuple(
                self._dispatch(UUID(row[0]))
                for row in self.db.connection.execute(
                    "SELECT id FROM dispatch_reservations WHERE run_id=? "
                    "AND state!='released' ORDER BY rowid",
                    (str(self.run_id),),
                ).fetchall()
            )

    def lose_ownership(self, *, at: datetime) -> None:
        """Fence all replacement work durably; reconciliation is a future manual operation."""
        with self._transaction():
            self._owned()
            self.db.connection.execute(
                "UPDATE coordinators SET ownership_lost=1 WHERE run_id=?", (str(self.run_id),)
            )
            self._event(
                "coordinator_ownership_lost", "Ownership interrupted; reconciliation required", at
            )
