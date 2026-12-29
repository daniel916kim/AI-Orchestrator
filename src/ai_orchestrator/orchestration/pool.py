"""Live graph ownership. Reservations are consumed once and never replayed."""

import asyncio
import json
import threading
from datetime import UTC, datetime
from uuid import UUID

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import CleanupObserved
from ai_orchestrator.domain.states import AttemptState, TaskState
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

from .backend import PtyExecutionBackend, PtyExecutionHandle
from .coordinator import Coordinator, Dispatch, OwnershipError
from .handoffs import HandoffError, Handoffs
from .integration import Integration
from .retry import StartupRetries, proven_startup_failure
from .run_validation import RunValidator
from .scheduler import TERMINAL_TASKS
from .submission import PreparedSubmission, RunSpec, prepare_submission
from .validation import ResultValidator


def now() -> datetime:
    return datetime.now(UTC)


class RunPool:
    def __init__(
        self,
        config: AppConfig,
        store: Store,
        backend: PtyExecutionBackend,
        validator: ResultValidator,
        coordinator: Coordinator,
        spec: RunSpec,
    ) -> None:
        self.config = config
        self.store = store
        self.backend = backend
        self.validator = validator
        self.coordinator = coordinator
        self.spec = spec
        self.handles: dict[UUID, PtyExecutionHandle] = {}
        self.jobs: dict[UUID, asyncio.Task[None]] = {}
        self.validations: set[asyncio.Task[None]] = set()
        self.cancelled = False
        self.failed = False
        self.git = asyncio.Lock()
        self.validation = asyncio.Semaphore(1)
        self.cancellation: asyncio.Task[None] | None = None
        self.integration_cancel = threading.Event()
        self.retry_cancel = asyncio.Event()
        self.integration_job: asyncio.Task[bool] | None = None
        self.integration_done = asyncio.Event()
        self.finalization_job: asyncio.Task[None] | None = None

    def _integrate(self) -> bool:
        with Database(self.config.state_dir) as db:
            integration = Integration(
                Coordinator(Store(db), self.coordinator.run_id, self.coordinator.owner_id),
                self.integration_cancel,
            )
            integration.run()
            return integration.clean

    async def _integration(self) -> None:
        async with self.git:
            if self.cancelled:
                return
            work = self.coordinator.reserve_work("git", at=now())
            if work is None:
                return
            clean = False
            try:
                self.integration_job = asyncio.create_task(asyncio.to_thread(self._integrate))
                clean = await asyncio.shield(self.integration_job)
            finally:
                try:
                    self.coordinator.finish_work(work, cleanup_confirmed=clean, at=now())
                finally:
                    self.integration_done.set()

    def _finalize_worker(self) -> None:
        from ai_orchestrator.storage.recovery import RecoveryRepository

        with Database(self.config.state_dir) as db:
            if RecoveryRepository(db).has_holds():
                return
            validator = RunValidator(
                Coordinator(Store(db), self.coordinator.run_id, self.coordinator.owner_id),
                self.integration_cancel,
                self.validator.runner,
            )
            planning = db.connection.execute(
                "SELECT * FROM planning_runs WHERE run_id=?", (str(self.coordinator.run_id),)
            ).fetchone()
            synthesis = False
            if planning is not None:
                from .plan_acceptance import Planning

                synthesis = (
                    Planning(validator.coordinator, self.config).authority().specification.synthesis
                    is not None
                )
            try:
                validator.validate()
            finally:
                if not synthesis:
                    validator.publish()

    async def _finalize(self) -> None:
        if self.finalization_job is None:
            self.finalization_job = asyncio.create_task(asyncio.to_thread(self._finalize_worker))
        await asyncio.shield(self.finalization_job)

    def _prepare(self, dispatch: Dispatch) -> PreparedSubmission:
        with Database(self.config.state_dir) as db:
            store = Store(db)
            row = db.connection.execute(
                "SELECT position FROM submitted_tasks WHERE task_id=?", (str(dispatch.task_id),)
            ).fetchone()
            return prepare_submission(
                self.spec.tasks[row["position"]].execution, self.config, store, dispatch=dispatch
            )

    def _snapshot(self, dispatch: Dispatch) -> None:
        with Database(self.config.state_dir) as db:
            coordinator = Coordinator(Store(db), dispatch.run_id, self.coordinator.owner_id)
            Handoffs(coordinator).snapshot(dispatch)

    async def _attempt(self, dispatch: Dispatch) -> None:
        handle: PtyExecutionHandle | None = None
        work: UUID | None = None
        preparation_clean = True
        preparation_reason = "preparation_failed"
        validation_slot = False
        try:
            async with self.git:
                if self.cancelled:
                    return
                work = self.coordinator.reserve_work("git", at=now(), dispatch_id=dispatch.id)
                if work is None:
                    raise RuntimeError("Git worker reservation refused")
                try:
                    prepared = await asyncio.to_thread(self._prepare, dispatch)
                except Exception as error:
                    preparation_clean = not getattr(error, "cleanup_uncertain", False)
                    if isinstance(error, HandoffError):
                        preparation_reason = "handoff_unverifiable"
                    raise
                finally:
                    self.coordinator.finish_work(
                        work, cleanup_confirmed=preparation_clean, at=now()
                    )
                    work = None
            if self.cancelled:
                return
            self.coordinator.prepared(dispatch.id, at=now())
            handle = await self.backend.start(
                ExecutionRequest(
                    prepared.task,
                    prepared.attempt,
                    prepared.workspace,
                    prepared.session,
                    prepared.profile,
                    prepared.profile.tested_versions[0],
                    dispatch_id=dispatch.id,
                ),
                coordinator_owner=self.coordinator.owner_id,
            )
            self.handles[dispatch.attempt_id] = handle
            # Cancellation may fence the run while backend.start is awaiting its
            # worker. The cancellation sweep cannot yet see this new handle.
            if self.cancelled:
                await handle.cancel("operator cancellation during client startup")
            result = await handle.collect_result()
            # Keep the session slot through validation. Otherwise
            # a queued client can launch while checks still execute for this task.
            validation_slot = (
                handle.cleanup_confirmed
                and not self.cancelled
                and self.store.attempts.get(dispatch.attempt_id).state is AttemptState.RUNNING
            )
            if not validation_slot:
                self.coordinator.finish(
                    dispatch.id, cleanup_confirmed=handle.cleanup_confirmed, at=now()
                )
            if not handle.cleanup_confirmed or self.cancelled:
                return
            if proven_startup_failure(result.submission, result.failure):
                retries = StartupRetries(self.coordinator)
                budget = (
                    self.spec.tasks[
                        self.store.db.connection.execute(
                            "SELECT position FROM submitted_tasks WHERE task_id=?",
                            (str(dispatch.task_id),),
                        ).fetchone()[0]
                    ]
                    .execution.limits.apply(self.store.runs.get(dispatch.run_id).limits)
                    .active_seconds_per_task
                )
                if retries.authorize(dispatch, budget=budget, at=now()):
                    # Bounded backoff is outside every database transaction. Cancellation
                    # wakes the wait and the coordinator rechecks all fences at consumption.
                    try:
                        await asyncio.wait_for(self.retry_cancel.wait(), timeout=0.1)
                    except TimeoutError:
                        pass
                    if self.cancelled:
                        return
                    replacement = retries.consume(dispatch.task_id, at=now())
                    if replacement is not None:
                        await self._attempt(replacement)
                        return
                task_record = self.store.tasks.get(dispatch.task_id)
                if task_record.state is TaskState.RUNNING:
                    self.store.tasks.transition(task_record, TaskState.FAILED, at=now())
                return
            attempt = self.store.attempts.get(dispatch.attempt_id)
            if attempt.state is AttemptState.RUNNING:
                async with self.validation, self.git:
                    if self.cancelled:
                        return
                    work = self.coordinator.reserve_work(
                        "validation", at=now(), dispatch_id=dispatch.id
                    )
                    if work is None:
                        raise RuntimeError("validation worker reservation refused")
                    git_work = self.coordinator.reserve_work("git", at=now())
                    if git_work is None:
                        raise RuntimeError("validation Git reservation refused")
                    task = asyncio.current_task()
                    assert task is not None
                    self.validations.add(task)
                    try:
                        report = await self.validator.validate(handle.owner)
                        self.coordinator.finish(
                            dispatch.id,
                            cleanup_confirmed=handle.cleanup_confirmed
                            and not (
                                report.result.failure is not None
                                and report.result.failure.code == "validation_cleanup_uncertain"
                            ),
                            at=now(),
                        )
                        validation_slot = False
                        if report.accepted and not self.cancelled:
                            try:
                                snapshot = asyncio.create_task(
                                    asyncio.to_thread(self._snapshot, dispatch)
                                )
                                try:
                                    await asyncio.shield(snapshot)
                                except asyncio.CancelledError:
                                    await asyncio.gather(snapshot, return_exceptions=True)
                                    raise
                            except (OSError, ValueError, TimeoutError):
                                # Keep accepted producer evidence; only its consumers block.
                                with self.store.db.transaction():
                                    self.store.db.connection.execute(
                                        "INSERT OR IGNORE INTO handoff_failures VALUES (?,?)",
                                        (str(dispatch.task_id), "snapshot_unverifiable"),
                                    )
                                    self.coordinator._event(
                                        "handoff_snapshot_failed",
                                        "Artifact snapshot unverifiable",
                                        now(),
                                        dispatch.task_id,
                                    )
                    finally:
                        self.validations.discard(task)
                        # Latest cleanup evidence also fences future dispatches.
                        row = self.store.db.connection.execute(
                            "SELECT id FROM events WHERE attempt_id=? AND kind='cleanup_observed' "
                            "ORDER BY id DESC LIMIT 1",
                            (str(dispatch.attempt_id),),
                        ).fetchone()
                        cleanup = self.store.events.list(
                            dispatch.run_id, after_id=row["id"] - 1, limit=1
                        )[0].payload
                        finished = self.store.db.connection.execute(
                            "SELECT 1 FROM events WHERE attempt_id=? "
                            "AND kind='validation_finished'",
                            (str(dispatch.attempt_id),),
                        ).fetchone()
                        started = self.store.db.connection.execute(
                            "SELECT 1 FROM events WHERE attempt_id=? AND kind='validation_started'",
                            (str(dispatch.attempt_id),),
                        ).fetchone()
                        clean = bool(
                            (finished or not started)
                            and isinstance(cleanup, CleanupObserved)
                            and cleanup.confirmed
                        )
                        self.coordinator.finish_work(git_work, cleanup_confirmed=clean, at=now())
                        self.coordinator.finish_work(work, cleanup_confirmed=clean, at=now())
                        work = None
        except asyncio.CancelledError:
            # Only validation is cancelled; its worker joins before propagating.
            if not self.cancelled:
                self.failed = True
                self._interrupt()
            raise
        except Exception:
            if handle is not None and not self.cancelled:
                self._interrupt()
            # A failed preparation has no live transport. Unknown Git cleanup holds capacity.
        finally:
            if validation_slot:
                assert handle is not None
                cleanup = self.store.db.connection.execute(
                    "SELECT payload FROM events WHERE attempt_id=? AND kind='cleanup_observed' "
                    "ORDER BY id DESC LIMIT 1",
                    (str(dispatch.attempt_id),),
                ).fetchone()
                evidence = json.loads(cleanup[0]) if cleanup else {}
                self.coordinator.finish(
                    dispatch.id,
                    cleanup_confirmed=handle.cleanup_confirmed
                    and all(
                        evidence.get(key) is True
                        for key in ("group_absent", "descriptors_closed", "tool_cleanup_verified")
                    ),
                    at=now(),
                )
            if handle is None:
                if self.cancelled:
                    try:
                        attempt = self.store.attempts.get(dispatch.attempt_id)
                    except KeyError:
                        pass
                    else:
                        if attempt.state is AttemptState.PENDING:
                            self.store.attempts.update(
                                attempt, attempt.transition(AttemptState.CANCELLED), at=now()
                            )
                self.coordinator.finish(
                    dispatch.id,
                    cleanup_confirmed=preparation_clean,
                    failure="cancelled" if self.cancelled else "failed",
                    at=now(),
                    reason="preparation_cancelled" if self.cancelled else preparation_reason,
                )

    def _interrupt(self) -> None:
        self.failed = True
        try:
            self.coordinator.lose_ownership(at=now())
        except OwnershipError:
            pass  # Already fenced; locally owned handles still require cancellation.

    async def run(self) -> None:
        while True:
            if not self.cancelled and not self.failed:
                try:
                    Handoffs(self.coordinator).refresh()
                    dispatches = self.coordinator.reserve_ready(at=now())
                except OwnershipError:
                    self.failed = True
                    dispatches = ()
                for dispatch in dispatches:
                    self.jobs[dispatch.attempt_id] = asyncio.create_task(self._attempt(dispatch))
            live = [task for task in self.jobs.values() if not task.done()]
            if not live:
                if self.cancelled and self.cancellation is not None:
                    await asyncio.shield(self.cancellation)
                    return
                if not self.cancelled and not self.failed:
                    Handoffs(self.coordinator).refresh()
                _, outcome, capacity = self.coordinator.inspect()
                if (
                    not self.cancelled
                    and not self.failed
                    and not capacity.cleanup_hold
                    and all(t.task.state in TERMINAL_TASKS for t in self.coordinator._tasks())
                    and not (
                        capacity.occupied_sessions
                        or capacity.occupied_validations
                        or capacity.occupied_preparations
                        or capacity.occupied_git
                    )
                    and self.integration_job is None
                ):
                    await self._integration()
                    _, outcome, capacity = self.coordinator.inspect()
                if (
                    all(t.task.state in TERMINAL_TASKS for t in self.coordinator._tasks())
                    or self.failed
                    or capacity.cleanup_hold
                ):
                    await self._finalize()
                # Integration, unavailable handoffs and ownership uncertainty are durable holds.
                pending_context = self.store.db.connection.execute(
                    "SELECT 1 FROM coordinator_requests r JOIN tasks t ON t.id=r.task_id "
                    "WHERE r.run_id=? AND r.resolved=0 AND t.state IN ('pending','ready')",
                    (str(self.coordinator.run_id),),
                ).fetchone()
                if (not self.coordinator.inspect()[0].dispatch or capacity.cleanup_hold) and (
                    not pending_context or self.cancelled or self.failed or capacity.cleanup_hold
                ):
                    await asyncio.gather(*self.jobs.values(), return_exceptions=True)
                    return
            await asyncio.sleep(0.02)

    def request_cancel(self) -> None:
        try:
            self.coordinator.cancel(at=now())  # Fence before acknowledging IPC.
        except OwnershipError:
            # Lost authority already forbids dispatch. Retain only live handle authority.
            self.failed = True
        self.cancelled = True
        self.integration_cancel.set()
        self.retry_cancel.set()
        if self.cancellation is None:
            self.cancellation = asyncio.create_task(self._cancel_owned())

    async def _cancel_owned(self) -> None:
        results = await asyncio.gather(
            *(h.cancel("operator cancellation") for h in self.handles.values()),
            return_exceptions=True,
        )
        if any(isinstance(result, BaseException) for result in results):
            self._interrupt()
        for task in tuple(self.validations):
            task.cancel()
        await asyncio.gather(*self.jobs.values(), return_exceptions=True)
        if self.integration_job is not None:
            await asyncio.gather(self.integration_job, return_exceptions=True)
            await self.integration_done.wait()
        # A collected attempt may still be queued for validation when the fence lands.
        for attempt_id in self.jobs.keys() | self.handles.keys():
            try:
                attempt = self.store.attempts.get(attempt_id)
            except KeyError:
                continue
            if attempt.state in (
                AttemptState.PENDING,
                AttemptState.STARTING,
                AttemptState.RUNNING,
                AttemptState.WAITING_FOR_INPUT,
                AttemptState.WAITING_FOR_INSPECTION,
            ):
                self.store.attempts.update(
                    attempt, attempt.transition(AttemptState.CANCELLED), at=now()
                )
        await self._finalize()

    async def close(self) -> None:
        self.request_cancel()
        assert self.cancellation is not None
        await self.cancellation
        _, _, capacity = self.coordinator.inspect()
        if (
            capacity.cleanup_hold
            or capacity.occupied_sessions
            or capacity.occupied_validations
            or capacity.occupied_preparations
            or capacity.occupied_git
        ):
            raise RuntimeError("owned graph cleanup remains unresolved")
