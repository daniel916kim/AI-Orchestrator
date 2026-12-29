"""Single-owner detached execution service with durable startup recovery inventory."""

import argparse
import asyncio
import hashlib
import json
import os
import signal
import sqlite3
import subprocess
import sys
import threading
import time
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from ai_orchestrator.config import AppConfig, ConfigurationError, load_config
from ai_orchestrator.domain.events import (
    CleanupObserved,
    Diagnostic,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    Observation,
)
from ai_orchestrator.domain.models import Capability
from ai_orchestrator.domain.planning import GoalSpec, bounded_json
from ai_orchestrator.domain.states import AttemptState, RunState, TaskState
from ai_orchestrator.execution import ExecutionRequest, UserInput
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import client_identity, inspect_plan, inspect_run, list_runs
from ai_orchestrator.storage.paths import require_private
from ai_orchestrator.storage.repositories import Store

from .backend import PtyExecutionBackend, PtyExecutionHandle
from .clarification import Clarifications
from .coordinator import Coordinator
from .ipc import (
    MAX_MESSAGE,
    VERSION,
    AlreadyRunning,
    Client,
    Ownership,
    ProtocolError,
    close_writer,
    endpoint,
    identifier,
    receive,
    send,
)
from .plan_acceptance import Planning, admit_goal
from .planned_run import PlannedRun
from .planning import parse_goal
from .pool import RunPool
from .reconciliation import Reconciliation
from .submission import (
    MAX_SPEC_BYTES,
    PreparedSubmission,
    RunSpec,
    TaskSpec,
    admit_submission,
    prepare_submission,
)
from .validation import ResultValidator

TERMINAL_RUNS = "'succeeded','failed','cancelled','interrupted'"
MAX_CONNECTIONS = 32
SHUTDOWN_SECONDS = 60.0


def configuration_digest(config: AppConfig) -> str:
    return hashlib.sha256(repr(config).encode()).hexdigest()


def _now() -> datetime:
    return datetime.now(UTC)


def _fields(params: dict[str, object], expected: set[str]) -> None:
    if set(params) != expected:
        raise ProtocolError("unexpected parameters")


def _reply(
    identity: str, *, result: object = None, error: str | None = None, version: int = VERSION
) -> dict[str, object]:
    return {
        "version": version,
        "id": identity,
        **({"error": error} if error is not None else {"result": result}),
    }


class Supervisor:
    def __init__(
        self,
        config: AppConfig,
        store: Store,
        *,
        backend: PtyExecutionBackend | None = None,
        validator: ResultValidator | None = None,
    ) -> None:
        from .maintenance import require_no_pending_cleanup

        require_no_pending_cleanup(store)
        self.config = config
        self.store = store
        self.backend = backend or PtyExecutionBackend(store)
        self.validator = validator or ResultValidator(store)
        self.instance_id = str(uuid4())
        self.stopping = asyncio.Event()
        self.connections: set[asyncio.Task[None]] = set()
        self.job: asyncio.Task[None] | None = None
        self.ready: asyncio.Future[dict[str, object]] | None = None
        self.handle: PtyExecutionHandle | None = None
        self.pool: RunPool | None = None
        self.planned: PlannedRun | None = None
        self.admitting = False
        self.shutdown_job: asyncio.Task[None] | None = None
        self.recovery = Reconciliation(store, self.instance_id)
        self.recovery.startup()
        self.recovery.reconcile_containers(config)
        self.recovery.inspect_git_effects()
        self.reconciliation_required = self.recovery.records.has_holds()

        try:
            self.backend.require_capacity()
        except (RuntimeError, sqlite3.Error):
            self.reconciliation_required = True

    def _remember(self, identity: str, response: dict[str, object]) -> None:
        with self.store.db.transaction():
            self.store.db.connection.execute(
                "UPDATE start_requests SET response=? WHERE id=? AND response IS NULL",
                (json.dumps(response, allow_nan=False), identity),
            )

    def _prepare(self, spec: TaskSpec) -> PreparedSubmission:
        # Workspace/Git I/O runs outside the event loop and owns its SQLite connection.
        with Database(self.config.state_dir) as database:
            return prepare_submission(spec, self.config, Store(database))

    async def _execute(self, identity: str, spec: TaskSpec) -> None:
        assert self.ready is not None
        ready = self.ready
        try:
            prepared = await asyncio.to_thread(self._prepare, spec)
            if self.stopping.is_set() or self.shutdown_job is not None:
                with self.store.db.transaction():
                    self.store.attempts.update(
                        prepared.attempt,
                        prepared.attempt.transition(AttemptState.CANCELLED),
                        at=_now(),
                    )
                    self.store.tasks.transition(prepared.task, TaskState.CANCELLED, at=_now())
                    self.store.runs.transition(prepared.run, RunState.CANCELLED, at=_now())
                    for payload in (
                        CleanupObserved(True, True, True),
                        ExecutionTimingObserved(0, stopped=True),
                    ):
                        self.store.events.append(
                            Observation(
                                EventScope.for_attempt(prepared.attempt.owner, prepared.session.id),
                                payload,
                                _now(),
                                EventSource.ENGINE,
                            )
                        )
                    self.store.events.append(
                        Observation(
                            EventScope(prepared.run.id),
                            Diagnostic(
                                "cancellation_requested", "Shutdown fenced prepared execution"
                            ),
                            _now(),
                            EventSource.ENGINE,
                        )
                    )
                response = _reply(identity, error="submission_rejected")
                self._remember(identity, response)
                ready.set_result(response)
                return
            request = ExecutionRequest(
                prepared.task,
                prepared.attempt,
                prepared.workspace,
                prepared.session,
                prepared.profile,
                prepared.profile.tested_versions[0],
            )
            self.handle = await self.backend.start(request)
            response = _reply(
                identity,
                result={
                    "run_id": str(prepared.run.id),
                    "attempt_id": str(prepared.attempt.owner.attempt_id),
                },
            )
            self._remember(identity, response)
            ready.set_result(response)
            await self.handle.collect_result()
            attempt = self.store.attempts.get(self.handle.owner.attempt_id)
            if attempt.state.value == "running" and not self.stopping.is_set():
                await self.validator.validate(self.handle.owner)
        except Exception:
            # Never log exceptions containing a brief, response, or subprocess output.
            # Persisted events/reports remain the source of detailed execution evidence.
            if not ready.done():
                response = _reply(identity, error="submission_rejected")
                self._remember(identity, response)
                ready.set_result(response)
            self.reconciliation_required = bool(
                self.store.db.connection.execute(
                    f"SELECT 1 FROM runs WHERE state NOT IN ({TERMINAL_RUNS}) LIMIT 1"
                ).fetchone()
            )
        finally:
            if not ready.done():
                # An interrupted preparation is never safe to repeat under the same ID.
                ready.set_result(_reply(identity, error="reconciliation_required"))

    def _admit(self, spec: RunSpec, identity: str) -> UUID:
        with Database(self.config.state_dir) as db:
            return admit_submission(spec, self.config, Store(db), request_id=UUID(identity)).run.id

    async def _start_graph(self, identity: str, spec: RunSpec) -> dict[str, object]:
        existing = self.store.db.connection.execute(
            "SELECT digest,response FROM start_requests WHERE id=?", (identity,)
        ).fetchone()
        if existing is not None:
            if existing["digest"] != spec.fingerprint():
                return _reply(identity, error="request_id_conflict")
            if existing["response"] is not None:
                return dict(json.loads(existing["response"]))
            return _reply(identity, error="reconciliation_required")
        if self.reconciliation_required or self.stopping.is_set():
            return _reply(identity, error="reconciliation_required")
        if (
            self.admitting
            or (self.job is not None and not self.job.done())
            or self.store.db.connection.execute(
                f"SELECT 1 FROM runs WHERE state NOT IN ({TERMINAL_RUNS}) LIMIT 1"
            ).fetchone()
        ):
            return _reply(identity, error="busy")
        self.backend.require_capacity()
        self.admitting = True
        try:
            run_id = await asyncio.to_thread(self._admit, spec, identity)
            coordinator = Coordinator(self.store, run_id, UUID(self.instance_id))
            coordinator.initialize(at=_now())
            self.planned = None
            self.pool = RunPool(
                self.config, self.store, self.backend, self.validator, coordinator, spec
            )
            if self.stopping.is_set() or self.shutdown_job is not None:
                self.pool.request_cancel()
            self.job = asyncio.create_task(self.pool.run())
            self.job.add_done_callback(self._job_finished)
            row = self.store.db.connection.execute(
                "SELECT response FROM start_requests WHERE id=?", (identity,)
            ).fetchone()
            return dict(json.loads(row["response"]))
        except Exception:
            if self.store.db.connection.execute(
                "SELECT 1 FROM run_submissions WHERE request_id=?", (identity,)
            ).fetchone():
                self.reconciliation_required = True
            raise
        finally:
            self.admitting = False

    async def _start_goal(self, identity: str, spec: GoalSpec) -> dict[str, object]:
        digest = hashlib.sha256(bounded_json(spec.to_mapping())).hexdigest()
        existing = self.store.db.connection.execute(
            "SELECT digest,response FROM start_requests WHERE id=?", (identity,)
        ).fetchone()
        if existing is not None:
            if existing["digest"] != digest:
                return _reply(identity, error="request_id_conflict")
            return (
                dict(json.loads(existing["response"]))
                if existing["response"] is not None
                else _reply(identity, error="reconciliation_required")
            )
        if self.reconciliation_required or self.stopping.is_set():
            return _reply(identity, error="reconciliation_required")
        if self.admitting or (self.job is not None and not self.job.done()):
            return _reply(identity, error="busy")
        if self.store.db.connection.execute(
            f"SELECT 1 FROM runs WHERE state NOT IN ({TERMINAL_RUNS}) LIMIT 1"
        ).fetchone():
            return _reply(identity, error="busy")
        self.backend.require_capacity()
        self.admitting = True
        try:

            def admit() -> UUID:
                with Database(self.config.state_dir) as db:
                    return admit_goal(
                        spec,
                        self.config,
                        Store(db),
                        request_id=UUID(identity),
                        owner_id=UUID(self.instance_id),
                    ).id

            run_id = await asyncio.to_thread(admit)
            self.pool = None
            self.handle = None
            self.planned = PlannedRun(
                self.config,
                self.store,
                self.backend,
                self.validator,
                Coordinator(self.store, run_id, UUID(self.instance_id)),
            )
            if self.stopping.is_set() or self.shutdown_job is not None:
                self.planned.request_cancel()
            self.job = asyncio.create_task(self.planned.run())
            self.job.add_done_callback(self._job_finished)
            row = self.store.db.connection.execute(
                "SELECT response FROM start_requests WHERE id=?", (identity,)
            ).fetchone()
            return dict(json.loads(row["response"]))
        except Exception:
            if self.store.db.connection.execute(
                "SELECT 1 FROM planning_runs WHERE request_id=?", (identity,)
            ).fetchone():
                self.reconciliation_required = True
            raise
        finally:
            self.admitting = False

    def _live_coordinator(self) -> Coordinator | None:
        if self.planned is not None:
            return self.planned.coordinator
        return self.pool.coordinator if self.pool is not None else None

    async def _start(self, identity: str, params: dict[str, object]) -> dict[str, object]:
        _fields(params, {"spec"})
        if len(json.dumps(params["spec"], ensure_ascii=False).encode()) > MAX_SPEC_BYTES:
            raise ProtocolError("specification exceeds size limit")
        if isinstance(params["spec"], dict) and params["spec"].get("schema_version") == 4:
            return await self._start_goal(
                identity, parse_goal(params["spec"], base_dir=self.config.base_dir)
            )
        graph_spec = RunSpec.from_mapping(params["spec"], base_dir=self.config.base_dir)
        if graph_spec.schema_version in (2, 3):
            return await self._start_graph(identity, graph_spec)
        assert graph_spec.legacy is not None
        spec = graph_spec.legacy
        digest = spec.fingerprint()
        existing = self.store.db.connection.execute(
            "SELECT digest,response FROM start_requests WHERE id=?",
            (identity,),
        ).fetchone()
        if existing is not None:
            if existing["digest"] != digest:
                return _reply(identity, error="request_id_conflict")
            if existing["response"] is not None:
                return dict(json.loads(existing["response"]))
            if self.job is not None and not self.job.done() and self.ready is not None:
                # At most one outstanding reservation exists in this process.
                return await asyncio.shield(self.ready)
            return _reply(identity, error="reconciliation_required")
        if self.stopping.is_set() or self.reconciliation_required:
            return _reply(identity, error="reconciliation_required")
        if (
            self.admitting
            or (self.job is not None and not self.job.done())
            or self.store.db.connection.execute(
                f"SELECT 1 FROM runs WHERE state NOT IN ({TERMINAL_RUNS}) LIMIT 1"
            ).fetchone()
        ):
            return _reply(identity, error="busy")
        if self.store.db.connection.execute(
            "SELECT 1 FROM start_requests WHERE response IS NULL LIMIT 1"
        ).fetchone():
            self.reconciliation_required = True
            return _reply(identity, error="reconciliation_required")
        self.backend.require_capacity()
        with self.store.db.transaction():
            self.store.db.connection.execute(
                "INSERT INTO start_requests(id,digest) VALUES (?,?)",
                (identity, digest),
            )
        self.pool = None
        self.planned = None
        self.ready = asyncio.get_running_loop().create_future()
        self.job = asyncio.create_task(self._execute(identity, spec))
        self.job.add_done_callback(self._job_finished)
        return await asyncio.shield(self.ready)

    def _job_finished(self, task: asyncio.Task[None]) -> None:
        if task is not self.job:
            return
        if not task.cancelled() and task.exception() is not None:
            self.reconciliation_required = True
        try:
            coordinator = self._live_coordinator()
            if coordinator is not None:
                _, _, capacity = coordinator.inspect()
                pool = self.planned.pool if self.planned is not None else self.pool
                self.reconciliation_required |= capacity.cleanup_hold or bool(pool and pool.failed)
            else:
                self.backend.require_capacity()
        except (RuntimeError, sqlite3.Error):
            self.reconciliation_required = True

    def _run(self, params: dict[str, object], extra: set[str] | None = None) -> UUID:
        _fields(params, {"run_id"} | (extra or set()))
        run_id = identifier(params["run_id"])
        self.store.runs.get(run_id)
        return run_id

    def _owned_handle(self, run_id: UUID, attempt_id: UUID | None = None) -> PtyExecutionHandle:
        if self.planned is not None and self.planned.coordinator.run_id == run_id:
            for role in (self.planned.planner, self.planned.synthesis):
                handle = role.handle
                if handle is not None and handle.owner.attempt_id == attempt_id:
                    return handle
            pool = self.planned.pool
            if pool is not None and attempt_id in pool.handles:
                return pool.handles[attempt_id]
            raise ProtocolError("input attempt is not owned by this supervisor")
        if self.pool is not None and self.pool.coordinator.run_id == run_id:
            if attempt_id is None or attempt_id not in self.pool.handles:
                raise ProtocolError("input attempt is not owned by this supervisor")
            return self.pool.handles[attempt_id]
        if self.handle is None or self.handle.owner.run_id != run_id:
            raise ProtocolError("run is not owned by this supervisor")
        return self.handle

    async def _dispatch(
        self,
        identity: str,
        method: str,
        params: dict[str, object],
        owner: UUID,
        claims: set[UUID],
    ) -> dict[str, object]:
        if method == "start":
            return await self._start(identity, params)
        if method == "recovery_inspect":
            _fields(params, {"run_id", "after"})
            recovery_run_id = (
                None if params["run_id"] is None else str(identifier(params["run_id"]))
            )
            after = "" if params["after"] == "" else str(identifier(params["after"]))
            return _reply(
                identity, result=self.recovery.records.inspect(run_id=recovery_run_id, after=after)
            )
        if method == "recovery_reconcile":
            _fields(params, {"recovery_id", "expected_revision"})
            recovery_id = str(identifier(params["recovery_id"]))
            revision = params["expected_revision"]
            if type(revision) is not int or revision < 0:
                raise ProtocolError("invalid recovery revision")
            if self.admitting or (self.job is not None and not self.job.done()):
                return _reply(identity, error="busy")
            try:
                record = self.recovery.reconcile(recovery_id, revision, config=self.config)
            except ValueError:
                return _reply(identity, error="cleanup_unresolved")
            self.reconciliation_required = self.recovery.records.has_holds()
            try:
                self.backend.require_capacity()
            except RuntimeError:
                self.reconciliation_required = True
            from dataclasses import asdict

            return _reply(
                identity,
                result={
                    "version": 1,
                    "record": asdict(record),
                    "reconciliation_required": self.reconciliation_required,
                },
            )
        if method == "status":
            _fields(params, set())
            coordinator = self._live_coordinator()
            result: object = {
                "instance_id": self.instance_id,
                "config_digest": configuration_digest(self.config),
                "configured_capacity": self.config.limits.max_sessions,
                "effective_capacity": (
                    self.store.runs.get(coordinator.run_id).limits.max_sessions
                    if coordinator
                    else 1
                ),
                "reservations": dict(
                    self.store.db.connection.execute(
                        "SELECT state,count(*) FROM dispatch_reservations "
                        "WHERE state!='released' GROUP BY state"
                    ).fetchall()
                ),
                "waiting_sessions": dict(
                    self.store.db.connection.execute(
                        "SELECT state,count(*) FROM attempts WHERE state IN "
                        "('waiting_for_input','waiting_for_inspection') GROUP BY state"
                    ).fetchall()
                ),
                "live_sessions": self.store.db.connection.execute(
                    "SELECT count(*) FROM sessions WHERE state IN ('starting','running')"
                ).fetchone()[0],
                "capacity": (
                    self.store.runs.get(coordinator.run_id).limits.max_sessions
                    if coordinator
                    else 1
                ),
                "occupied_sessions": (
                    coordinator.inspect()[2].occupied_sessions
                    if coordinator
                    else int(self.job is not None and not self.job.done())
                ),
                "cleanup_hold": (
                    coordinator.inspect()[2].cleanup_hold
                    if coordinator
                    else self.reconciliation_required
                    or bool(
                        self.handle is not None
                        and self.job is not None
                        and self.job.done()
                        and not self.handle.cleanup_confirmed
                    )
                ),
                "active": self.job is not None and not self.job.done(),
                "reconciliation_required": self.reconciliation_required,
                "recovery_hold_count": self.recovery.records.inspect()["hold_count"],
                "recovery": self.recovery.records.inspect(),
                "stopping": self.stopping.is_set(),
            }
        elif method == "list":
            _fields(params, {"after"})
            cursor = params["after"]
            if not isinstance(cursor, str) or len(cursor) > 36:
                raise ProtocolError("invalid list cursor")
            if cursor:
                identifier(cursor)
            result = list_runs(self.store, cursor)
        elif method == "inspect":
            run_id = self._run(params)
            result = inspect_run(self.store, run_id)
        elif method == "plan":
            result = inspect_plan(self.store, self._run(params))
        elif method in {"plan_accept", "plan_reject"}:
            run_id = self._run(params, {"proposal_id", "revision", "digest"})
            proposal_id = identifier(params["proposal_id"])
            revision, digest = params["revision"], params["digest"]
            if type(revision) is not int or not 0 <= revision <= 2**63 - 1:
                raise ProtocolError("invalid proposal revision")
            if (
                not isinstance(digest, str)
                or len(digest) != 64
                or any(c not in "0123456789abcdef" for c in digest)
            ):
                raise ProtocolError("invalid proposal digest")
            # Fixed local operator identity survives reconnects; model text cannot supply it.
            flow = self.planned
            if flow is not None and flow.coordinator.run_id == run_id:
                if method == "plan_accept":
                    flow.accept(proposal_id, revision, digest, operator="local_operator")
                else:
                    flow.reject(proposal_id, revision, digest, operator="local_operator")
            else:
                # A saved decision can be acknowledged after owner loss, never executed again.
                from ai_orchestrator.storage.planning import PlanningRepository

                row = PlanningRepository(self.store.db).proposal(run_id, proposal_id)
                if row["decision"] is None:
                    raise ProtocolError("proposal has no live review owner")
                planning = Planning(
                    Coordinator(self.store, run_id, UUID(self.instance_id)), self.config
                )
                if method == "plan_accept":
                    planning.accept(proposal_id, revision, digest, operator="local_operator")
                else:
                    planning.reject(proposal_id, revision, digest, operator="local_operator")
            result = {
                "run_id": str(run_id),
                "proposal_id": str(proposal_id),
                "revision": revision,
                "digest": digest,
                "decision": "accepted" if method == "plan_accept" else "rejected",
            }
        elif method == "cancel":
            run_id = self._run(params)
            if self.planned is not None and self.planned.coordinator.run_id == run_id:
                self.planned.request_cancel()
                return _reply(identity, result={"acknowledged": True, "cleanup_confirmed": False})
            if self.pool is not None and self.pool.coordinator.run_id == run_id:
                self.pool.request_cancel()
                return _reply(identity, result={"acknowledged": True, "cleanup_confirmed": False})
            handle = self._owned_handle(run_id)
            if self.job is not None and not self.job.done():
                await handle.cancel("operator cancellation")
                # Validation owns a separate cleanup-aware cancellation path.
                if self.store.db.connection.execute(
                    "SELECT 1 FROM events WHERE attempt_id=? AND kind='validation_started'",
                    (str(handle.owner.attempt_id),),
                ).fetchone():
                    self.job.cancel()
                    await asyncio.gather(self.job, return_exceptions=True)
            result = {"acknowledged": True, "cleanup_confirmed": handle.cleanup_confirmed}
        elif method in {
            "inspection_claim",
            "inspection_release",
            "inspection_action",
            "manual_input",
            "confirm_completion",
        }:
            from .inspection import Inspections

            extra = {"request_id"}
            if method in {"inspection_action", "manual_input", "confirm_completion"}:
                extra.add("cursor")
            if method == "inspection_action":
                extra.add("action")
            if method == "manual_input":
                extra.add("content")
            run_id = self._run(params, extra)
            request_id = identifier(params["request_id"])
            inspection = Inspections(self.store).get(request_id)
            handle = self._owned_handle(run_id, inspection.owner.attempt_id)
            if inspection.owner != handle.owner or inspection.session_id != handle.session_id:
                raise ProtocolError("inspection belongs to another session")
            result = {"accepted": True}
            if method == "inspection_claim":
                await handle.claim_inspection(request_id, owner)
                claims.add(request_id)
            elif method == "inspection_release":
                await handle.release_inspection(request_id, owner)
                claims.discard(request_id)
            else:
                cursor = params["cursor"]
                if type(cursor) is not int or not 0 <= cursor <= 2**63 - 1:
                    raise ProtocolError("invalid evidence cursor")
                if method == "manual_input":
                    content = params["content"]
                    if not isinstance(content, str):
                        raise ProtocolError("invalid manual input")
                    delivery = await handle.submit_manual_input(
                        UserInput(request_id, handle.owner, owner, content), cursor=cursor
                    )
                    result = {"accepted": True, "delivery": delivery}
                else:
                    action = params.get("action", "confirm_completion")
                    if (
                        not isinstance(action, str)
                        or action not in {"wait", "continue", "confirm_completion"}
                        or (method == "inspection_action" and action == "confirm_completion")
                    ):
                        raise ProtocolError("unsupported inspection action")
                    assert isinstance(action, str)
                    await handle.inspect(request_id, owner, cursor=cursor, action=action)
        elif method in {"claim", "respond", "release"}:
            extra = {"request_id", "content"} if method == "respond" else {"request_id"}
            run_id = self._run(params, extra)
            request_id = identifier(params["request_id"])
            coordinator_request = self.store.db.connection.execute(
                "SELECT run_id FROM coordinator_requests WHERE id=?", (str(request_id),)
            ).fetchone()
            if coordinator_request is not None:
                coordinator = self._live_coordinator()
                if (
                    coordinator is None
                    or coordinator_request[0] != str(run_id)
                    or coordinator.run_id != run_id
                ):
                    raise ProtocolError("clarification is not owned by this supervisor")
                clarification = Clarifications(coordinator)
                if method == "claim":
                    clarification.claim(request_id, owner, at=_now())
                    claims.add(request_id)
                elif method == "release":
                    clarification.release(request_id, owner, at=_now())
                    claims.discard(request_id)
                else:
                    content = params["content"]
                    if not isinstance(content, str):
                        raise ProtocolError("invalid clarification answer")
                    clarification.respond(request_id, owner, content, at=_now())
                    claims.discard(request_id)
                return _reply(identity, result={"acknowledged": True})
            request = self.store.inputs.get(request_id)
            handle = self._owned_handle(run_id, request.owner.attempt_id)
            if request.owner != handle.owner:
                raise ProtocolError("input belongs to another attempt")
            if method == "claim":
                handle.request.profile.capabilities.require(Capability.LIVE_INPUT)
                await handle.claim_input(request_id, owner)
                claims.add(request_id)
            elif method == "release":
                self.store.inputs.release(request_id, owner, at=_now())
                claims.discard(request_id)
            else:
                content = params["content"]
                if not isinstance(content, str) or len(content.encode()) > 4096:
                    raise ProtocolError("invalid input size")
                await handle.submit_input(UserInput(request_id, handle.owner, owner, content))
                claims.discard(request_id)
            result = {"acknowledged": True}
        elif method == "stop":
            _fields(params, set())
            coordinator = self._live_coordinator()
            if coordinator is not None and coordinator.inspect()[2].cleanup_hold:
                return _reply(identity, error="cleanup_unresolved")
            if self.handle is not None and (self.job is None or self.job.done()):
                try:
                    self.backend.require_capacity()
                except RuntimeError:
                    return _reply(identity, error="cleanup_unresolved")
            self.stopping.set()
            if self.planned is not None:
                self.planned.request_cancel()
            elif self.pool is not None:
                self.pool.request_cancel()
            elif self.handle is not None:
                await self.handle.cancel("supervisor shutdown")
            result = {"acknowledged": True}
        else:
            return _reply(identity, error="unsupported_operation")
        return _reply(identity, result=result)

    async def _subscribe(
        self,
        identity: str,
        params: dict[str, object],
        reader: asyncio.StreamReader,
        writer: asyncio.StreamWriter,
        version: int = VERSION,
    ) -> None:
        run_id = self._run(params, {"after"})
        cursor = params["after"]
        if type(cursor) is not int or not 0 <= cursor <= 2**63 - 1:
            raise ProtocolError("invalid event cursor")
        await send(writer, _reply(identity, result={"subscribed": True}, version=version))
        disconnected = asyncio.create_task(reader.read(1))
        try:
            while not disconnected.done():
                # Query committed rows after the last sent ID on every iteration.
                # There is no in-memory replay/live handoff and no subscriber queue.
                events = self.store.events.list(run_id, after_id=cursor, limit=32)
                for event in events:
                    client = (
                        client_identity(self.store, event.scope.attempt_id)
                        if (event.scope.attempt_id is not None)
                        else None
                    )
                    await send(
                        writer,
                        _reply(
                            identity,
                            result={
                                "event": event.to_dict(),
                                "client": client,
                            },
                            version=version,
                        ),
                    )
                    cursor = event.id
                if not events:
                    await asyncio.sleep(0.05)
        finally:
            disconnected.cancel()
            await asyncio.gather(disconnected, return_exceptions=True)

    async def connection(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        task = asyncio.current_task()
        assert task is not None
        if len(self.connections) >= MAX_CONNECTIONS:
            writer.close()
            return
        self.connections.add(task)
        owner = uuid4()
        claims: set[UUID] = set()
        try:
            while True:
                identity = str(uuid4())
                message = await receive(reader, idle=True)
                version = VERSION
                try:
                    if set(message) != {"version", "id", "method", "params"} or (
                        type(message["version"]) is not int
                    ):
                        raise ProtocolError("invalid protocol envelope")
                    requested_version = message["version"]
                    assert isinstance(requested_version, int)
                    version = requested_version
                    identity = str(identifier(message["id"]))
                    if version not in {1, 2, 3, 4}:
                        await send(
                            writer, _reply(identity, error="unsupported_version", version=version)
                        )
                        continue
                    method, params = message["method"], message["params"]
                    if not isinstance(method, str) or not isinstance(params, dict):
                        raise ProtocolError("invalid request")
                    goal_start = (
                        method == "start"
                        and isinstance(params.get("spec"), dict)
                        and params["spec"].get("schema_version") == 4
                    )
                    if (
                        method in {"plan", "plan_accept", "plan_reject"} or goal_start
                    ) and version < 4:
                        await send(
                            writer, _reply(identity, error="unsupported_operation", version=version)
                        )
                        continue
                    if method in {"recovery_inspect", "recovery_reconcile"} and version < 3:
                        await send(
                            writer, _reply(identity, error="unsupported_operation", version=version)
                        )
                        continue
                    if method in {
                        "inspection_claim",
                        "inspection_release",
                        "inspection_action",
                        "manual_input",
                        "confirm_completion",
                    } and message["version"] not in {2, 4}:
                        await send(
                            writer, _reply(identity, error="unsupported_operation", version=version)
                        )
                        continue
                    if method == "subscribe":
                        await self._subscribe(identity, params, reader, writer, message["version"])
                        break
                    response = await self._dispatch(identity, method, params, owner, claims)
                except sqlite3.Error:
                    self.reconciliation_required = True
                    response = _reply(identity, error="storage_unavailable")
                except (ValueError, KeyError, RuntimeError, PermissionError):
                    response = _reply(identity, error="request_rejected")
                response["version"] = version
                await send(writer, response)
        except (OSError, TimeoutError, asyncio.IncompleteReadError, ValueError):
            writer.transport.abort()
        finally:
            for request_id in claims:
                try:
                    from .inspection import Inspections

                    try:
                        Inspections(self.store).release(request_id, owner)
                        continue
                    except KeyError:
                        pass
                    coordinator = self._live_coordinator()
                    if coordinator is not None:
                        Clarifications(coordinator).release(request_id, owner, at=_now())
                    self.store.inputs.release(request_id, owner, at=_now())
                except sqlite3.Error:
                    self.reconciliation_required = True
                except (ValueError, KeyError):
                    pass
            try:
                await close_writer(writer)
            finally:
                self.connections.discard(task)

    async def _shutdown_owned(self) -> None:
        # Keep the listener available while joining admission, checks and transports.
        if self.planned is not None:
            self.planned.request_cancel()
        elif self.pool is not None:
            self.pool.request_cancel()
        while self.admitting:
            await asyncio.sleep(0.02)
        if self.planned is not None:
            self.planned.request_cancel()
            if self.job is not None:
                await asyncio.gather(self.job, return_exceptions=True)
            if self.planned.pool is not None:
                await self.planned.pool.close()
            capacity = self.planned.coordinator.inspect()[2]
            if (
                capacity.cleanup_hold
                or capacity.occupied_sessions
                or capacity.occupied_preparations
                or capacity.occupied_validations
                or capacity.occupied_git
            ):
                raise RuntimeError("owned role cleanup remains unresolved")
        elif self.pool is not None:
            await self.pool.close()
            if self.job is not None:
                await asyncio.gather(self.job, return_exceptions=True)
        elif self.job is not None and not self.job.done():
            if self.ready is not None:
                await asyncio.shield(self.ready)
            if self.handle is not None:
                await self.handle.cancel("supervisor shutdown")
            self.job.cancel()
            await asyncio.gather(self.job, return_exceptions=True)
        await self.backend.aclose()
        if self.handle is not None:
            self.backend.require_capacity()

    async def _bounded_shutdown(self) -> None:
        if self.shutdown_job is None or (
            self.shutdown_job.done() and self.shutdown_job.exception() is not None
        ):
            self.shutdown_job = asyncio.create_task(self._shutdown_owned())
        try:
            await asyncio.wait_for(asyncio.shield(self.shutdown_job), SHUTDOWN_SECONDS)
        except TimeoutError:
            # Do not cancel a worker join or abandon live cleanup authority on timeout.
            self.reconciliation_required = True
            with self.store.db.transaction():
                for row in self.store.db.connection.execute(
                    f"SELECT id FROM runs WHERE state NOT IN ({TERMINAL_RUNS})"
                ).fetchall():
                    self.store.events.append(
                        Observation(
                            EventScope(UUID(row[0])),
                            Diagnostic(
                                "shutdown_cleanup_unresolved", "Shutdown cleanup deadline exceeded"
                            ),
                            _now(),
                            EventSource.ENGINE,
                        )
                    )
            raise

    async def serve(self, ownership: Ownership) -> None:
        listener = ownership.listener()
        try:
            server = await asyncio.start_unix_server(
                self.connection,
                sock=listener,
                limit=MAX_MESSAGE + 4,
            )
        except BaseException:
            listener.close()
            raise
        loop = asyncio.get_running_loop()
        for signum in (signal.SIGINT, signal.SIGTERM):
            loop.add_signal_handler(signum, self.stopping.set)
        try:
            while True:
                await self.stopping.wait()
                try:
                    await self._bounded_shutdown()
                except Exception:
                    self.reconciliation_required = True
                    self.stopping.clear()
                    print(
                        "Shutdown refused: owned cleanup requires reconciliation.",
                        file=sys.stderr,
                        flush=True,
                    )
                    continue
                break
        finally:
            server.close()
            await server.wait_closed()
            connections = tuple(self.connections)
            for task in connections:
                task.cancel()
            await asyncio.gather(*connections, return_exceptions=True)
            for signum in (signal.SIGINT, signal.SIGTERM):
                loop.remove_signal_handler(signum)


async def ensure_running(
    state_dir: Path,
    *,
    config_path: Path | None = None,
    timeout: float = 10.0,
    launch: tuple[str, ...] | None = None,
) -> Client:
    """Connect or launch, then complete a bounded status handshake.

    `launch` is a trusted embedding/test dependency, never accepted over IPC.
    No PID discovery, saved-process signaling, or automatic attempt recovery occurs.
    """
    if not 0 < timeout <= 60:
        raise ValueError("readiness timeout must be in (0,60]")
    path = endpoint(state_dir)
    deadline = time.monotonic() + timeout
    command = launch or (
        sys.executable,
        "-m",
        __name__,
        "--state-dir",
        str(state_dir.absolute()),
        *(("--config", str(config_path.absolute())) if config_path else ()),
    )
    process: subprocess.Popen[bytes] | None = None
    while time.monotonic() < deadline:
        try:
            async with asyncio.timeout(max(0, deadline - time.monotonic())):
                client = await Client.connect(state_dir)
                try:
                    response = await client.request("status")
                    if "error" in response:
                        raise ProtocolError("readiness rejected")
                    if config_path is not None:
                        expected = replace(load_config(config_path), state_dir=state_dir.absolute())
                        result = response.get("result")
                        if not isinstance(result, dict) or result.get(
                            "config_digest"
                        ) != configuration_digest(expected):
                            raise ConfigurationError(
                                "running supervisor uses different configuration"
                            )
                    return client
                except BaseException:
                    await client.close()
                    raise
        except (FileNotFoundError, ConnectionRefusedError, TimeoutError, ConnectionResetError):
            if process is None:
                log = path.parent / "supervisor.log"
                fd = os.open(
                    log,
                    os.O_CREAT | os.O_WRONLY | os.O_APPEND | os.O_NOFOLLOW | os.O_NONBLOCK,
                    0o600,
                )
                try:
                    require_private(log, directory=False)
                    if os.fstat(fd).st_nlink != 1:
                        raise PermissionError("service log must not have hard links")
                    process = subprocess.Popen(
                        (
                            sys.executable,
                            "-m",
                            "ai_orchestrator.transport._service_log",
                            str(fd),
                            *command,
                        ),
                        stdin=subprocess.DEVNULL,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.DEVNULL,
                        pass_fds=(fd,),
                        start_new_session=True,
                        close_fds=True,
                    )
                    threading.Thread(target=process.wait, daemon=True).start()
                finally:
                    os.close(fd)
            # A zero exit may be the loser of simultaneous startup; let its peer bind.
            if process.poll() not in (None, 0):
                raise RuntimeError(
                    "supervisor launch failed; inspect the private service log"
                ) from None
            await asyncio.sleep(min(0.05, max(0, deadline - time.monotonic())))
    raise TimeoutError("supervisor readiness timed out; inspect the private service log")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--state-dir", type=Path, required=True)
    parser.add_argument("--config", type=Path)
    args = parser.parse_args()
    config = replace(load_config(args.config), state_dir=args.state_dir.absolute())
    try:
        with Ownership(config.state_dir) as ownership, Database(config.state_dir) as database:
            asyncio.run(Supervisor(config, Store(database)).serve(ownership))
    except AlreadyRunning:
        return 0
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
