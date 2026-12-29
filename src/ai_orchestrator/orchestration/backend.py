"""Asynchronous handles backed by one PTY/adapter/SQLite owner thread per execution."""

import asyncio
import concurrent.futures
import errno
import json
import queue
import threading
import time
from collections import deque
from collections.abc import AsyncGenerator, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from ai_orchestrator.adapters.base import (
    ClientAdapter,
    ManualInputMode,
    validate_adapter_observations,
)
from ai_orchestrator.adapters.registry import create_adapter
from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    ArtifactRecorded,
    CleanupObserved,
    ClientFailureObserved,
    ClientSessionObserved,
    CompletionObserved,
    Diagnostic,
    Event,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    InputAcknowledged,
    InputRequested,
    ManualControlObserved,
    Observation,
    OutputRecorded,
    Payload,
    SubmissionObserved,
    UsageReported,
)
from ai_orchestrator.domain.models import (
    Attempt,
    AttemptRef,
    AttemptResult,
    Capability,
    Failure,
    InputKind,
    InputRequest,
    InputStatus,
    Support,
    UnsupportedCapability,
    Usage,
)
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
)
from ai_orchestrator.domain.timing import ActiveClock
from ai_orchestrator.execution import ExecutionRequest, UserInput
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store
from ai_orchestrator.transport.container import ContainerScope
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport

from .inspection import Inspections
from .retry import carried_seconds, proven_startup_failure
from .submission import SpecificationError, TaskSpec
from .workspaces import write_private_json


def _now() -> datetime:
    return datetime.now(UTC)


class BackendError(RuntimeError):
    """Execution/control failed, without embedding task input or client output."""


class BackendBusy(BackendError):
    """Capacity is occupied, or prior execution/cleanup is unresolved."""


@dataclass(frozen=True, slots=True)
class BackendOptions:
    startup_seconds: float = 15
    input_ack_seconds: float = 5
    io_seconds: float = 1
    grace_seconds: float = 1.5
    poll_seconds: float = 0.02
    max_pending_observations: int = 256
    max_client_events: int = 4096
    command_capacity: int = 8

    def __post_init__(self) -> None:
        for name in (
            "startup_seconds",
            "input_ack_seconds",
            "io_seconds",
            "grace_seconds",
            "poll_seconds",
        ):
            value = getattr(self, name)
            v.number(value, name)
            if value <= 0:
                raise ValueError("backend deadlines must be positive")
        for name in ("max_pending_observations", "max_client_events", "command_capacity"):
            v.integer(getattr(self, name), name, minimum=1)


@dataclass(slots=True)
class _Input:
    response: UserInput
    future: concurrent.futures.Future[None]
    deadline: float = 0


@dataclass(slots=True)
class _Inspect:
    request_id: UUID
    operator: UUID
    cursor: int
    action: str
    future: concurrent.futures.Future[None]
    response: UserInput | None = None


class PtyExecutionHandle:
    """Replay committed events without allocating a per-subscriber output queue."""

    def __init__(self, backend: "PtyExecutionBackend", request: ExecutionRequest) -> None:
        self.backend = backend
        self.request = request
        self._loop = asyncio.get_running_loop()
        self._changed = asyncio.Event()
        self._notice_pending = threading.Event()
        self._done = threading.Event()
        self._cancel = threading.Event()
        self._control_lock = threading.Lock()
        self._sealed = False
        self._reason = "Cancellation requested"
        self._cancel_ack: concurrent.futures.Future[None] = concurrent.futures.Future()
        self._result: concurrent.futures.Future[AttemptResult] = concurrent.futures.Future()
        self._commands: queue.Queue[_Input | _Inspect] = queue.Queue(
            backend.options.command_capacity
        )
        self.cleanup_confirmed = False
        self._thread = threading.Thread(target=_Worker(self).run, name=f"pty-{self.session_id}")

    @property
    def owner(self) -> AttemptRef:
        return self.request.attempt.owner

    @property
    def session_id(self) -> UUID:
        return self.request.session.id

    def _check_loop(self) -> None:
        if asyncio.get_running_loop() is not self._loop:
            raise BackendError("execution handle belongs to another event loop")

    def _notify(self) -> None:
        if self._notice_pending.is_set():
            return
        self._notice_pending.set()

        def deliver() -> None:
            self._notice_pending.clear()
            self._changed.set()

        try:
            self._loop.call_soon_threadsafe(deliver)
        except RuntimeError:
            self._notice_pending.clear()  # A closed observer loop does not stop execution.

    def _seal(self) -> None:
        with self._control_lock:
            self._sealed = True

    async def events(self, *, after_event_id: int = 0) -> AsyncGenerator[Event, None]:
        self._check_loop()
        v.integer(after_event_id, "event cursor", minimum=0)
        cursor = after_event_id
        while True:
            self._changed.clear()
            batch = self.backend.store.events.list(
                self.owner.run_id,
                attempt_id=self.owner.attempt_id,
                after_id=cursor,
                limit=128,
            )
            if batch:
                for event in batch:
                    cursor = event.id
                    yield event
                continue
            if self._done.is_set():
                return
            await self._changed.wait()

    async def claim_input(self, request_id: UUID, owner_id: UUID) -> InputRequest:
        self._check_loop()
        request = self.backend.store.inputs.get(request_id)
        self.request.profile.capabilities.require(Capability.LIVE_INPUT)
        if (
            request.owner != self.owner
            or self._done.is_set()
            or self._sealed
            or self._cancel.is_set()
        ):
            raise ValueError("input request does not belong to this live attempt")
        claimed = self.backend.store.inputs.claim(request_id, owner_id, at=_now())
        self._notify()
        return claimed

    async def claim_inspection(self, request_id: UUID, operator: UUID) -> None:
        self._check_loop()
        self.request.profile.capabilities.require(Capability.LIVE_INPUT)
        with self._control_lock:
            if self._sealed or self._cancel.is_set() or self._done.is_set():
                raise BackendError("execution no longer accepts control")
            Inspections(self.backend.store).claim(request_id, self.owner, self.session_id, operator)
        self._notify()

    async def release_inspection(self, request_id: UUID, operator: UUID) -> None:
        self._check_loop()
        inspections = Inspections(self.backend.store)
        request = inspections.get(request_id)
        if request.owner != self.owner or request.session_id != self.session_id:
            raise ValueError("inspection belongs to another execution")
        inspections.release(request_id, operator)
        self._notify()

    async def inspect(self, request_id: UUID, operator: UUID, *, cursor: int, action: str) -> None:
        """Explicit decisions: continue observing, confirm a wait, or confirm completion.

        Completion remains conditional on a clean exit, cleanup and independent checks.
        """
        if action not in {"continue", "wait", "confirm_completion"}:
            raise ValueError("unsupported inspection action")
        await self._inspection_command(
            _Inspect(request_id, operator, cursor, action, concurrent.futures.Future())
        )

    async def submit_manual_input(self, response: UserInput, *, cursor: int) -> str:
        """An accepted write is uncertain consumption; callers must never replay it."""
        if response.owner != self.owner:
            raise ValueError("manual input belongs to another execution")
        try:
            if len(response.content.encode("utf-8")) > 4096:
                raise ValueError("manual input exceeds the bounded input size")
        except UnicodeError:
            raise ValueError("manual input must be valid UTF-8") from None
        await self._inspection_command(
            _Inspect(
                response.request_id,
                response.input_owner_id,
                cursor,
                "input",
                concurrent.futures.Future(),
                response,
            )
        )
        return "uncertain"

    async def _inspection_command(self, command: _Inspect) -> None:
        self._check_loop()
        with self._control_lock:
            if self._sealed or self._cancel.is_set():
                raise BackendError("execution no longer accepts control")
            try:
                self._commands.put_nowait(command)
            except queue.Full:
                raise BackendBusy("control command queue is full") from None
        await asyncio.shield(asyncio.wrap_future(command.future))

    async def submit_input(self, response: UserInput) -> None:
        self._check_loop()
        if not isinstance(response, UserInput) or response.owner != self.owner:
            raise ValueError("input response belongs to another attempt")
        try:
            if len(response.content) > 4096 or len(response.content.encode("utf-8")) > 4096:
                raise ValueError("input response exceeds the bounded input size")
        except UnicodeError:
            raise ValueError("input response must be valid UTF-8") from None
        command = _Input(response, concurrent.futures.Future())
        with self._control_lock:
            if self._sealed or self._cancel.is_set():
                raise BackendError("execution no longer accepts input")
            try:
                self._commands.put_nowait(command)
            except queue.Full:
                raise BackendBusy("input command queue is full") from None
        await asyncio.shield(asyncio.wrap_future(command.future))

    async def cancel(self, reason: str) -> None:
        self._check_loop()
        v.text(reason, "cancellation reason")
        if len(reason) > 1024:
            raise ValueError("cancellation reason is too long")
        try:
            reason.encode("utf-8")
        except UnicodeError:
            raise ValueError("cancellation reason must be valid UTF-8") from None
        with self._control_lock:
            if self._sealed:
                return  # Execution already crossed its final commit boundary.
            if not self._cancel.is_set():
                self._reason = reason
                self._cancel.set()
        await asyncio.shield(asyncio.wrap_future(self._cancel_ack))

    async def collect_result(self) -> AttemptResult:
        self._check_loop()
        return await asyncio.shield(asyncio.wrap_future(self._result))


def _registered_adapter(request: ExecutionRequest) -> ClientAdapter:
    metadata = request.workspace.path.parent / "metadata"
    if metadata.is_symlink() or (metadata / "spec.json").is_symlink():
        raise BackendError("prepared task metadata cannot use symlinks")
    specification = TaskSpec.load(metadata / "spec.json")
    if (
        request.task.specification_digest is not None
        and specification.fingerprint() != request.task.specification_digest
    ):
        raise BackendError("prepared task specification changed after authorization")
    profile_allowed = (
        specification.client_profile == request.profile.name
        if specification.client_profile
        else not specification.client_candidates
        or request.profile.name in specification.client_candidates
    )
    if (
        not profile_allowed
        or specification.artifact_paths != request.task.criteria.artifact_paths
        or tuple(check.name for check in specification.checks) != request.task.criteria.check_names
    ):
        raise BackendError("prepared task specification does not match execution records")
    return create_adapter(request.profile, specification.requirements)


class PtyExecutionBackend:
    """Attempt-keyed execution owners under the supervisor capacity fence.

    store belongs to the caller's event-loop thread. Each worker opens its own
    Database and owns all adapter/transport access. Injected adapter factories
    are trusted implementation/test dependencies, never task-supplied code.
    """

    def __init__(
        self,
        store: Store,
        *,
        options: BackendOptions | None = None,
        adapter_factory: Callable[[ExecutionRequest], ClientAdapter] = _registered_adapter,
        boundary_factory: Callable[[ExecutionRequest, Store], ContainerScope] | None = None,
    ) -> None:
        self.store = store
        self.options = options or BackendOptions()
        self.adapter_factory = adapter_factory
        self.boundary_factory = boundary_factory
        self._active: PtyExecutionHandle | None = None
        self._handles: dict[UUID, PtyExecutionHandle] = {}

    def require_capacity(self) -> None:
        """Check admission before workspace allocation under supervisor ownership."""
        self._require_capacity()

    def _require_capacity(self, *, graph: bool = False) -> None:
        from ai_orchestrator.storage.recovery import RecoveryRepository, unresolved_resource

        if RecoveryRepository(self.store.db).has_holds():
            raise BackendBusy("durable recovery holds block execution")
        if self._active is not None and not graph:
            if not self._active._done.is_set() or not self._active.cleanup_confirmed:
                raise BackendBusy("execution or cleanup is unresolved")
            self._active = None
        if self.store.db.connection.execute(
            "SELECT 1 FROM events s WHERE s.kind='validation_started' AND NOT EXISTS "
            "(SELECT 1 FROM events f WHERE f.attempt_id=s.attempt_id "
            "AND f.kind='validation_finished') "
            "AND "
            + unresolved_resource("validation", "CAST(s.id AS TEXT)")
            + " "
            + (
                "AND NOT EXISTS (SELECT 1 FROM coordinator_work w WHERE w.kind='validation' "
                "AND w.released=0 AND w.dispatch_id IN (SELECT d.id FROM dispatch_reservations d "
                "WHERE d.attempt_id=s.attempt_id)) "
                if graph
                else ""
            )
            + "LIMIT 1"
        ).fetchone():
            raise BackendBusy("validation is active or needs explicit reconciliation")
        for row in self.store.db.connection.execute(
            "SELECT id FROM sessions s WHERE (state IN ('starting','running') OR "
            "(state!='created' AND NOT EXISTS (SELECT 1 FROM events e "
            "WHERE e.attempt_id=s.attempt_id AND e.kind='cleanup_observed'))) AND "
            + unresolved_resource("sessions", "s.id")
        ):
            if not graph or UUID(row["id"]) not in self._handles:
                raise BackendBusy("persisted execution needs explicit reconciliation")
        if any(h._done.is_set() and not h.cleanup_confirmed for h in self._handles.values()):
            raise BackendBusy("owned cleanup is unresolved")
        rows = self.store.db.connection.execute(
            "SELECT id,run_id,attempt_id FROM events WHERE kind='cleanup_observed' AND id IN "
            "(SELECT max(id) FROM events WHERE kind='cleanup_observed' GROUP BY attempt_id)"
            " AND " + unresolved_resource("attempts", "events.attempt_id")
        )
        for row in rows:
            event = self.store.events.list(
                UUID(row["run_id"]),
                attempt_id=UUID(row["attempt_id"]),
                after_id=int(row["id"]) - 1,
                limit=1,
            )[0]
            if not isinstance(event.payload, CleanupObserved) or not event.payload.confirmed:
                raise BackendBusy("persisted cleanup uncertainty blocks replacement execution")

    async def start(
        self, request: ExecutionRequest, *, coordinator_owner: UUID | None = None
    ) -> PtyExecutionHandle:
        asyncio.get_running_loop()
        if self.store.db.connection.in_transaction:
            raise BackendError("cannot start execution inside an outer transaction")
        with self.store.db.transaction():
            graph = coordinator_owner is not None
            self._require_capacity(graph=graph)
            if graph:
                row = self.store.db.connection.execute(
                    "SELECT d.state,c.owner_id,c.cancelled,c.ownership_lost "
                    "FROM dispatch_reservations d "
                    "JOIN coordinators c ON c.run_id=d.run_id "
                    "WHERE d.id=? AND d.attempt_id=? AND d.session_id=?",
                    (
                        str(request.dispatch_id),
                        str(request.attempt.owner.attempt_id),
                        str(request.session.id),
                    ),
                ).fetchone()
                if (
                    row is None
                    or row["state"] != "running"
                    or row["cancelled"]
                    or row["ownership_lost"]
                    or row["owner_id"] != str(coordinator_owner)
                ):
                    raise BackendError("launch requires a live coordinator reservation")
                if request.session.id in self._handles:
                    raise BackendBusy("attempt already launched")
            selection = self.store.db.connection.execute(
                "SELECT evidence FROM client_selections WHERE task_id=?", (str(request.task.id),)
            ).fetchone()
            if request.task.role.value != "worker":
                if not graph or coordinator_owner is None:
                    raise BackendError("role execution requires coordinator ownership")
                # Role launch uses the saved selection and phase, never worker routing.
                role = self.store.db.connection.execute(
                    "SELECT r.selection,r.active_seconds,p.phase FROM role_executions r "
                    "JOIN planning_runs p ON p.run_id=r.run_id WHERE r.task_id=?",
                    (str(request.task.id),),
                ).fetchone()
                expected = "planning" if request.task.role.value == "planner" else "synthesis"
                if role is None or role["phase"] != expected:
                    raise BackendError("role phase no longer authorizes launch")
                selection = {"evidence": role["selection"]}
            if graph and selection is None:
                submission = self.store.db.connection.execute(
                    "SELECT specification_version FROM run_submissions WHERE run_id=?",
                    (str(request.task.run_id),),
                ).fetchone()
                if submission is not None and submission["specification_version"] == 3:
                    raise BackendError("version-3 execution requires its durable client selection")
            if selection is not None:
                evidence = json.loads(selection["evidence"])
                if (
                    evidence["profile_id"] != str(request.profile.id)
                    or evidence["selected_profile"] != request.profile.name
                    or evidence["adapter_kind"] != request.profile.adapter_kind
                    or evidence["tested_version"] != request.client_version
                ):
                    raise BackendError("execution differs from the admitted client selection")
            for repository, record in (
                (self.store.tasks, request.task),
                (self.store.attempts, request.attempt),
                (self.store.workspaces, request.workspace),
                (self.store.sessions, request.session),
                (self.store.profiles, request.profile),
            ):
                identifier = record.owner.attempt_id if isinstance(record, Attempt) else record.id
                if repository.get(identifier) != record:
                    raise BackendError("execution request differs from durable records")
            workspace_root = request.workspace.path.resolve()
            if (
                (request.task.dependencies and not graph)
                or not request.workspace.path.is_dir()
                or request.workspace.path.is_symlink()
                or workspace_root == self.store.db.paths.root
                or not workspace_root.is_relative_to(self.store.db.paths.root)
            ):
                raise BackendError("backend requires one prepared task and an existing workspace")
            run = self.store.runs.get(request.task.run_id)
            if run.state is not (RunState.RUNNING if graph else RunState.PENDING):
                raise BackendError("run state does not authorize launch")
            now = _now()
            if not graph:
                self.store.runs.transition(run, RunState.RUNNING, at=now)
                self.store.tasks.transition(request.task, TaskState.RUNNING, at=now)
            self.store.attempts.update(
                request.attempt, request.attempt.transition(AttemptState.STARTING), at=now
            )
            self.store.sessions.update(
                request.session, request.session.transition(ProcessState.STARTING), at=now
            )
        handle = PtyExecutionHandle(self, request)
        if not graph:
            self._active = handle
        self._handles[handle.session_id] = handle
        try:
            handle._thread.start()
        except BaseException:
            try:
                with self.store.db.transaction():
                    now = _now()
                    result = AttemptResult(
                        handle.owner,
                        SubmissionState.NOT_SUBMITTED,
                        CompletionState.NOT_OBSERVED,
                        ProcessState.LOST,
                        failure=Failure(
                            "owner_start_failed", "Execution owner could not start.", False
                        ),
                    )
                    attempt = self.store.attempts.get(handle.owner.attempt_id)
                    session = self.store.sessions.get(handle.session_id)
                    task = self.store.tasks.get(handle.owner.task_id)
                    run = self.store.runs.get(handle.owner.run_id)
                    self.store.sessions.update(
                        session, session.transition(ProcessState.LOST), at=now
                    )
                    self.store.attempts.update(
                        attempt,
                        replace(attempt.transition(AttemptState.FAILED), result=result),
                        at=now,
                    )
                    self.store.tasks.transition(task, TaskState.FAILED, at=now)
                    if not graph:
                        self.store.runs.transition(run, RunState.FAILED, at=now)
                    self.store.events.append(
                        Observation(
                            EventScope.for_attempt(handle.owner, handle.session_id),
                            CleanupObserved(True, True, True),
                            now,
                            EventSource.ENGINE,
                        )
                    )
                handle.cleanup_confirmed = True
                handle._result.set_result(result)
                self._active = None
            finally:
                if not handle._result.done():
                    handle._result.set_exception(
                        BackendError("owner startup could not be finalized")
                    )
                handle._done.set()
                handle._seal()
            raise BackendError("could not start execution owner") from None
        return handle

    async def aclose(self) -> None:
        async def close(handle: PtyExecutionHandle) -> None:
            try:
                if not handle._done.is_set():
                    await handle.cancel("Execution backend shutdown")
                await handle.collect_result()
            finally:
                if handle._thread.ident is not None:
                    await asyncio.to_thread(handle._thread.join)

        outcomes = await asyncio.gather(
            *(close(h) for h in self._handles.values()), return_exceptions=True
        )
        if any(isinstance(result, BaseException) for result in outcomes):
            raise BackendError("execution cleanup requires reconciliation")


class _Abort(Exception):
    def __init__(self, code: str) -> None:
        self.code = code


class _Worker:
    def __init__(self, handle: PtyExecutionHandle) -> None:
        self.handle = handle
        self.request = handle.request
        self.options = handle.backend.options
        self.adapter: ClientAdapter | None = None
        self.transport: PtyTransport | None = None
        self.boundary: ContainerScope | None = None
        self.boundary_closed = False
        self.pending: deque[Observation] = deque()
        self.adapter_broken = False
        self.callback_error = False
        self.prepared = False
        self.spawn_attempted = False
        self.terminal = False
        self.aborting = False
        self.client_events = 0
        self.usage = Usage()
        self.failure: Failure | None = None
        self.inflight: _Input | None = None
        self.manual_completion = False
        self.manual_mode: ManualInputMode | None = None
        self.manual_control: ManualControlObserved | None = None
        self.finishing = False
        self.cleanup_owner = uuid4()
        self.output_offset = 0
        self.output_truncated = False
        self.output_events = 0
        self.capture_failure_reported = False
        self.last_output = time.monotonic()
        self.last_timing = time.monotonic()
        self.timing_events = 0

    def run(self) -> None:
        result: AttemptResult | None = None
        try:
            with Database(self.handle.backend.store.db.state_dir) as database:
                self.store = Store(database)
                self.attempt = self.store.attempts.get(self.handle.owner.attempt_id)
                self.task = self.store.tasks.get(self.handle.owner.task_id)
                self.session = self.store.sessions.get(self.handle.session_id)
                self.run_record = self.store.runs.get(self.handle.owner.run_id)
                self.limits = self.run_record.limits
                if self.request.dispatch_id is not None:
                    specification = TaskSpec.load(
                        self.request.workspace.path.parent / "metadata" / "spec.json"
                    )
                    self.limits = specification.limits.apply(self.limits)
                    if self.task.role.value != "worker":
                        role = self.store.db.connection.execute(
                            "SELECT active_seconds FROM role_executions WHERE task_id=?",
                            (str(self.task.id),),
                        ).fetchone()
                        self.limits = replace(self.limits, active_seconds_per_task=role[0])
                self.clock = replace(
                    ActiveClock.start(self.handle.owner, time.monotonic()),
                    elapsed=carried_seconds(self.store, self.handle.owner.attempt_id),
                )
                self.carried_active = self.clock.elapsed
                try:
                    self._execute()
                except Exception as error:
                    code = error.code if isinstance(error, _Abort) else "execution_error"
                    message = "Execution stopped; inspect private history."
                    if isinstance(
                        error, (ConfigurationError, SpecificationError, UnsupportedCapability)
                    ) or (isinstance(error, BackendError) and not self.spawn_attempted):
                        code, message = "preflight_rejected", str(error)
                    self.aborting = True
                    self._reload()
                    self.failure = self.failure or Failure(code, message, self.spawn_attempted)
                result = self._finish()
        except BaseException:
            # Persistence/adapter faults must not leave PTYs owned by a dead worker.
            self.adapter_broken = True
            if self.transport is not None:
                try:
                    self.transport.close()
                except BaseException:
                    pass
            if self.boundary is not None:
                try:
                    self.boundary.close()
                except BaseException:
                    pass
            self.handle.cleanup_confirmed = False
        finally:
            self.handle._seal()
            self._reject_inputs()
            if not self.handle._cancel_ack.done():
                self.handle._cancel_ack.set_exception(
                    BackendError("execution ended before cancellation acknowledgement")
                )
            self.handle._done.set()
            if result is None:
                self.handle._result.set_exception(
                    BackendError("execution finalization failed; replacement execution is blocked")
                )
            else:
                self.handle._result.set_result(result)
            self.handle._notify()

    def _reload(self) -> None:
        self.attempt = self.store.attempts.get(self.handle.owner.attempt_id)
        self.task = self.store.tasks.get(self.handle.owner.task_id)
        self.session = self.store.sessions.get(self.handle.session_id)
        self.run_record = self.store.runs.get(self.handle.owner.run_id)

    def _observe(self, payload: Payload) -> None:
        self.store.events.append(
            Observation(
                EventScope.for_attempt(self.handle.owner, self.handle.session_id),
                payload,
                _now(),
                EventSource.ENGINE,
            )
        )

    def _update_attempt(self, current: Attempt) -> None:
        if current != self.attempt:
            self.store.attempts.update(self.attempt, current, at=_now())
            self.attempt = current

    def _timing(self) -> None:
        self._observe(
            ExecutionTimingObserved(
                self.clock.seconds(time.monotonic()),
                self.clock.waiting_request_id,
                self.clock.stopped,
            )
        )
        self.last_timing = time.monotonic()
        self.timing_events += 1

    def _receive(self, data: bytes) -> None:
        if self.adapter_broken:
            return
        assert self.adapter is not None
        try:
            observations = self.adapter.feed(data, observed_at=_now())
            self._enqueue(observations)
        except Exception:
            self.adapter_broken = True
            self.callback_error = True
            self.pending.clear()

    def _enqueue(self, observations: tuple[Observation, ...]) -> None:
        validate_adapter_observations(self.request, observations)
        if len(observations) + len(self.pending) > self.options.max_pending_observations:
            raise BackendError("adapter observation buffer exceeded")
        self.pending.extend(observations)

    def _startup_active(self) -> None:
        if self.handle._cancel.is_set():
            raise _Abort("cancelled")
        elapsed = self.clock.seconds(time.monotonic())
        if elapsed >= self.limits.active_seconds_per_task:
            raise _Abort("active_deadline")
        if elapsed - self.carried_active >= self.options.startup_seconds:
            raise _Abort("startup_deadline")

    def _execute(self) -> None:
        self._timing()
        self._observe(Diagnostic("startup_started", "Fresh execution owner started"))
        self._startup_active()
        container = self.request.profile.container
        if container is not None:
            factory = self.handle.backend.boundary_factory
            self.boundary = (
                factory(self.request, self.store)
                if factory is not None
                else ContainerScope(
                    self.request.profile.executable,
                    container,
                    self.store.db.paths.directory("containers") / str(self.handle.session_id),
                )
            )
            elapsed = self.clock.seconds(time.monotonic())
            self.boundary.limit_launches(
                time.monotonic()
                + min(
                    self.options.startup_seconds - (elapsed - self.carried_active),
                    self.limits.active_seconds_per_task - elapsed,
                ),
                self.handle._cancel,
            )
        adapter_request = self.request
        context = ""
        if self.request.dispatch_id is not None and self.request.task.role.value == "worker":
            from .clarification import Clarifications
            from .coordinator import Coordinator

            row = self.store.db.connection.execute(
                "SELECT owner_id FROM coordinators WHERE run_id=?", (str(self.handle.owner.run_id),)
            ).fetchone()
            coordinator = Coordinator(self.store, self.handle.owner.run_id, UUID(row[0]))
            context = Clarifications(coordinator).context(self.handle.owner.task_id)
            adapter_request = replace(
                self.request,
                task=replace(self.request.task, brief=self.request.task.brief + context),
            )
        self.adapter = self.handle.backend.adapter_factory(adapter_request)
        invocation = self.adapter.prepare(adapter_request)
        self.manual_mode = invocation.manual_input
        self.prepared = True
        if (
            invocation.cwd.resolve() != self.request.workspace.path.resolve()
            or (invocation.executable if container is not None else invocation.executable.resolve())
            != (
                Path(container.client_executable)
                if container is not None
                else self.request.profile.executable.resolve()
            )
            or invocation.size != self.request.session.size
        ):
            raise BackendError(
                "adapter invocation does not match the requested client/workspace/session"
            )
        if not invocation.requires_process_exit:
            raise BackendError("initial backend requires one-shot process exit")
        self._startup_active()
        if self.boundary is not None:
            try:
                self.boundary.verify_version(
                    self.request.client_version, self.request.workspace.path
                )
                self._startup_active()
                invocation = self.boundary.prepare(invocation)
            except OSError as error:
                self._startup_active()
                if error.errno in (errno.EAGAIN, errno.ENOMEM, errno.ETIMEDOUT):
                    raise _Abort("startup_transient") from error
                raise
            except Exception:
                self._startup_active()
                raise
            self._startup_active()
        evidence = self.store.db.paths.directory("invocations") / f"{self.handle.session_id}.json"
        if evidence.exists() or evidence.is_symlink():
            raise BackendError("existing invocation evidence cannot be replaced")
        write_private_json(
            evidence,
            {
                "version": 1,
                "phase": "prepared_before_spawn",
                "run_id": str(self.handle.owner.run_id),
                "attempt_id": str(self.handle.owner.attempt_id),
                "session_id": str(self.handle.session_id),
                "profile_id": str(self.request.profile.id),
                "profile_version": self.request.client_version,
                "executable": str(invocation.executable),
                "arguments": tuple(
                    argument.replace(context, "\n[Private coordinator context omitted]")
                    if context
                    else argument
                    for argument in invocation.arguments
                ),
                "cwd": str(invocation.cwd),
                "rows": invocation.size.rows,
                "columns": invocation.size.columns,
                "environment_overrides": dict(invocation.environment),
                "requires_process_exit": invocation.requires_process_exit,
                "manual_input_verified": self.manual_mode is not None,
                "manual_identity_confirms_startup": bool(
                    self.manual_mode and self.manual_mode.identity_confirms_startup
                ),
                "manual_completion_confirmation": bool(
                    self.manual_mode and self.manual_mode.completion_confirmation
                ),
            },
        )
        self._observe(
            Diagnostic(
                "client_identity",
                json.dumps(
                    {
                        "profile": self.request.profile.name,
                        "adapter": self.request.profile.adapter_kind,
                        "version": self.request.client_version,
                        "manual_input_verified": self.manual_mode is not None,
                        "manual_completion_confirmation": bool(
                            self.manual_mode and self.manual_mode.completion_confirmation
                        ),
                    },
                    ensure_ascii=True,
                ),
            )
        )
        output = self.store.db.paths.directory("transcripts") / str(self.handle.session_id)
        config = PtyConfig.from_invocation(
            invocation,
            output,
            timeout=self.options.startup_seconds,
            grace=self.options.grace_seconds,
            transcript_cap=self.limits.transcript_bytes_per_session,
        )
        try:
            self.transport = PtyTransport(config, on_output=self._receive)
        except OSError as error:
            if error.errno in (errno.EAGAIN, errno.ENOMEM, errno.ETIMEDOUT):
                raise _Abort("startup_transient") from error
            raise
        if self.handle._cancel.is_set():
            raise _Abort("cancelled")
        if self.clock.seconds(time.monotonic()) >= self.limits.active_seconds_per_task:
            raise _Abort("active_deadline")
        with self.store.db.transaction():
            self._observe(
                Diagnostic("submission_intent", "Client launch may execute supplied task")
            )
            self._update_attempt(replace(self.attempt, submission=SubmissionState.UNKNOWN))
        self.handle._notify()
        self.spawn_attempted = True
        self.transport.__enter__()
        while self.transport.returncode is None and not self.transport.launch_failed:
            changes_before = self.store.db.connection.total_changes
            if self.handle._cancel.is_set():
                raise _Abort("cancelled")
            if self.callback_error:
                raise _Abort("adapter_error")
            self._io_deadline()
            self._commands()
            if self.inflight is not None and time.monotonic() >= self.inflight.deadline:
                self._uncertain_input()
            self.transport.deadline = self._io_deadline()
            self.transport.pump(self.options.poll_seconds)
            self._refresh_process()
            if self.handle._cancel.is_set():
                raise _Abort("cancelled")
            if self.callback_error:
                raise _Abort("adapter_error")
            self._apply()
            if (
                self.attempt.completion is CompletionState.AMBIGUOUS
                and self.attempt.state is not AttemptState.WAITING_FOR_INSPECTION
                and not self.manual_completion
            ):
                raise _Abort("ambiguous_completion")
            self._output()
            if self.capture_failure_reported:
                raise _Abort("transcript_capture_failed")
            if time.monotonic() - self.last_timing >= 30 and self.timing_events < 64:
                self._timing()
            if self.store.db.connection.total_changes != changes_before:
                self.handle._notify()

    def _io_deadline(self) -> float:
        now = time.monotonic()
        elapsed = self.clock.seconds(now)
        remaining = self.limits.active_seconds_per_task - elapsed
        if remaining <= 0:
            raise _Abort("active_deadline")
        interface_ready = bool(
            self.manual_mode
            and self.manual_mode.identity_confirms_startup
            and self.session.client_session_id is not None
        )
        if self.attempt.submission is not SubmissionState.SUBMITTED and not interface_ready:
            startup = self.options.startup_seconds - (elapsed - self.carried_active)
            if startup <= 0:
                raise _Abort("startup_deadline")
            remaining = min(remaining, startup)
        # Confirmed input waits pause active/startup clocks, not control I/O.
        return now + (
            self.options.io_seconds
            if self.clock.active_since is None
            else min(self.options.io_seconds, remaining)
        )

    def _refresh_process(self) -> None:
        transport = self.transport
        if transport is None:
            return
        if transport.client_pid is not None and self.session.state is ProcessState.STARTING:
            current = self.session.transition(
                ProcessState.RUNNING, process=transport.client_identity()
            )
            self.store.sessions.update(self.session, current, at=_now())
            self.session = current
        if transport.closed and self.session.state in (ProcessState.STARTING, ProcessState.RUNNING):
            exit_code = (
                self.boundary.exit_code if self.boundary is not None else transport.returncode
            )
            current = (
                self.session.transition(ProcessState.LOST)
                if exit_code is None
                else self.session.transition(
                    ProcessState.EXITED,
                    exit_code=exit_code,
                )
            )
            self.store.sessions.update(self.session, current, at=_now())
            self.session = current

    def _apply(self) -> None:
        while self.pending:
            observation = self.pending.popleft()
            self.client_events += 1
            if self.client_events > self.options.max_client_events:
                self.adapter_broken = True
                self.pending.clear()
                raise _Abort("client_event_limit")
            payload = observation.payload
            with self.store.db.transaction():
                if isinstance(payload, InputRequested):
                    self.task = self.store.tasks.get(self.task.id)
                    if self.terminal or self.task.state is TaskState.CANCELLED:
                        self._observe(Diagnostic("late_input_ignored", "Execution is terminating."))
                        continue
                    if (
                        not payload.confirmed
                        or payload.kind is InputKind.UNKNOWN
                        or self.request.profile.capabilities.live_input is not Support.SUPPORTED
                    ):
                        self.store.events.append(
                            replace(
                                observation,
                                payload=Diagnostic(
                                    "unrecognized_or_unsupported_input",
                                    "Retained prompt needs inspection.",
                                ),
                            )
                        )
                        self._inspection("unrecognized_or_unsupported_input")
                        continue
                    if self.attempt.state is AttemptState.WAITING_FOR_INSPECTION:
                        self._observe(
                            Diagnostic("input_during_inspection", "Resolve inspection first.")
                        )
                        continue
                    request = InputRequest(
                        payload.request_id,
                        self.handle.owner,
                        payload.kind,
                        "Client requests input; inspect the transcript.",
                        observation.observed_at,
                        confirmed=payload.confirmed,
                    )
                    self.attempt = self.store.inputs.open(request, source=EventSource.CLIENT)
                    self.task = self.store.tasks.transition(
                        self.task, TaskState.WAITING_FOR_INPUT, at=_now()
                    )
                elif isinstance(payload, ArtifactRecorded):
                    # The client does not provide independent verification or a
                    # trusted file-to-ID mapping. Step 5 records actual artifacts.
                    self._observe(
                        Diagnostic(
                            "unverified_artifact_signal",
                            "Client artifact signal retained in raw output.",
                        )
                    )
                    continue
                else:
                    self.store.events.append(observation)
                    if isinstance(payload, ManualControlObserved) and not self.terminal:
                        if not self.manual_mode or not self.manual_mode.staged_completion:
                            raise BackendError(
                                "adapter supplied unsupported terminal control state"
                            )
                        if self.session.state is not ProcessState.RUNNING:
                            continue  # Terminal teardown redraws cannot revive execution.
                        if self.finishing and payload.stage == "unknown":
                            continue
                        preserved_intent = (
                            self.manual_completion and payload.stage == "exit-confirm"
                        )
                        inspections = Inspections(self.store)
                        old_inspection = inspections.current(self.session.id)
                        if old_inspection is not None:
                            inspections.resolve(
                                old_inspection,
                                "new_terminal_observation",
                                inspections.cursor(self.session.id),
                            )
                        self.manual_control = payload
                        if self.clock.waiting_request_id is not None:
                            now = time.monotonic()
                            self.clock = replace(
                                self.clock,
                                last_observed=now,
                                active_since=now,
                                waiting_request_id=None,
                            )
                            self._timing()
                        self._inspection(f"terminal:{payload.stage}:{payload.fingerprint}")
                        self.manual_completion = preserved_intent
                    elif isinstance(payload, SubmissionObserved) and not self.terminal:
                        if payload.state is SubmissionState.NOT_SUBMITTED:
                            raise BackendError("client cannot undo the uncertain spawn boundary")
                        state = self.attempt.state
                        if (
                            state is AttemptState.STARTING
                            and payload.state is SubmissionState.SUBMITTED
                        ):
                            state = AttemptState.RUNNING
                        self._update_attempt(
                            replace(self.attempt, state=state, submission=payload.state)
                        )
                    elif isinstance(payload, CompletionObserved) and not self.terminal:
                        if payload.state is CompletionState.AMBIGUOUS:
                            self._update_attempt(replace(self.attempt, completion=payload.state))
                            if not (
                                self.manual_completion and self.session.state is ProcessState.EXITED
                            ):
                                self._inspection("ambiguous_completion")
                        elif self.attempt.state is AttemptState.WAITING_FOR_INSPECTION:
                            # New, verified protocol evidence may resolve uncertainty.
                            if payload.state is CompletionState.CONFIRMED:
                                self._resume_inspection("protocol_completion")
                                self._update_attempt(
                                    replace(self.attempt, completion=payload.state)
                                )
                        elif self.attempt.completion is not CompletionState.AMBIGUOUS:
                            self._update_attempt(replace(self.attempt, completion=payload.state))
                    elif isinstance(payload, ClientSessionObserved):
                        if self.session.client_session_id not in (None, payload.client_session_id):
                            raise BackendError("client session identity changed")
                        current = replace(self.session, client_session_id=payload.client_session_id)
                        self.store.sessions.update(self.session, current, at=_now())
                        self.session = current
                    elif isinstance(payload, UsageReported):
                        self.usage = payload.usage
                    elif isinstance(payload, ClientFailureObserved):
                        self.failure = self.failure or payload.failure
                        if self.manual_mode and self.manual_mode.staged_completion:
                            raise _Abort("supervised_client_failure")
                    elif isinstance(payload, InputAcknowledged) and not self.terminal:
                        self._ack_input(payload)
            if isinstance(payload, InputRequested) and payload.confirmed:
                self.clock = self.clock.pause_for_input(request, time.monotonic())
                self._timing()
            if (
                isinstance(payload, InputAcknowledged)
                and not self.terminal
                and self.inflight is not None
            ):
                resolved = self.store.inputs.get(payload.request_id)
                if self.clock.waiting_request_id is not None:
                    self.clock = self.clock.resume(resolved, time.monotonic())
                self._timing()
                self.inflight.future.set_result(None)
                self.inflight = None
            self.handle._notify()

    def _ack_input(self, payload: InputAcknowledged) -> None:
        if self.inflight is None or self.inflight.response.request_id != payload.request_id:
            if self.store.db.connection.execute(
                "SELECT 1 FROM input_deliveries WHERE request_id=? AND session_id=? "
                "AND state='uncertain'",
                (str(payload.request_id), str(self.session.id)),
            ).fetchone():
                self._observe(
                    Diagnostic("late_input_acknowledgement", "Retained without resumption.")
                )
                return
            raise BackendError("unexpected client input acknowledgement")
        response = self.inflight.response
        self.store.db.connection.execute(
            "UPDATE input_deliveries SET state='acknowledged' WHERE request_id=?",
            (str(response.request_id),),
        )
        resolved = self.store.inputs.resolve(
            response.request_id, response.input_owner_id, InputStatus.RESPONDED, at=_now()
        )
        self._update_attempt(self.attempt.resume(resolved))
        self.task = self.store.tasks.transition(self.task, TaskState.RUNNING, at=_now())

    def _commands(self) -> None:
        assert self.adapter is not None and self.transport is not None
        for _ in range(self.options.command_capacity):
            try:
                command = self.handle._commands.get_nowait()
            except queue.Empty:
                break
            if isinstance(command, _Inspect):
                self._inspect_command(command)
                continue
            try:
                if self.handle._cancel.is_set() or self.terminal:
                    raise ValueError("execution is terminating")
                if self.inflight is not None:
                    raise ValueError("response is already in flight")
                request = self.store.inputs.get(command.response.request_id)
                command.response.validate_for(request, self.request.profile)
                if (
                    self.attempt.pending_input_id != request.id
                    or self.session.state is not ProcessState.RUNNING
                    or self.transport.returncode is not None
                ):
                    raise ValueError("input is no longer live")
                if self.store.db.connection.execute(
                    "SELECT 1 FROM input_deliveries WHERE request_id=?", (str(request.id),)
                ).fetchone():
                    raise ValueError("response delivery already attempted")
                if not request.confirmed or request.kind is InputKind.UNKNOWN:
                    raise ValueError("unknown prompts cannot receive automatic responses")
                data = self.adapter.encode_input(command.response)
                if not isinstance(data, bytes) or len(data) > 4096:
                    raise ValueError("encoded input exceeds the bounded write size")
            except Exception:
                command.future.set_exception(
                    ValueError("input response is stale, unsupported, or unowned")
                )
                continue
            # Commit intent before crossing the irreversible PTY write boundary.
            try:
                with self.store.db.transaction():
                    current = self.store.inputs.get(command.response.request_id)
                    command.response.validate_for(current, self.request.profile)
                    self.store.db.connection.execute(
                        "INSERT INTO input_deliveries VALUES (?,?,?,'started')",
                        (
                            str(current.id),
                            str(self.session.id),
                            str(command.response.input_owner_id),
                        ),
                    )
            except Exception:
                command.future.set_exception(BackendError("delivery intent could not be committed"))
                continue
            self.inflight = command
            command.deadline = time.monotonic() + self.options.input_ack_seconds
            self._observe(
                Diagnostic(
                    "input_delivery_started",
                    "Response delivery attempted; awaiting client acknowledgement.",
                )
            )
            self.transport.deadline = self._io_deadline()
            try:
                self.transport.send(data)
            except Exception:
                self._uncertain_input()

    def _uncertain_input(self) -> None:
        assert self.inflight is not None
        command = self.inflight
        self.store.db.connection.execute(
            "UPDATE input_deliveries SET state='uncertain' WHERE request_id=?",
            (str(command.response.request_id),),
        )
        command.future.set_exception(BackendError("input consumption is uncertain; never replay"))
        self.inflight = None
        if self.manual_mode is None:
            raise _Abort("input_delivery_uncertain")
        with self.store.db.transaction():
            self._inspection("input_delivery_uncertain")

    def _inspection(self, reason: str) -> None:
        assert self.transport is not None
        live = (
            not self.terminal
            and not self.handle._cancel.is_set()
            and self.session.state is ProcessState.RUNNING
            and self.transport.returncode is None
            and not self.transport.closed
            and self.manual_mode is not None
            and self.request.profile.capabilities.live_input is Support.SUPPORTED
        )
        self.manual_completion = False
        self._output(force=True)
        inspections = Inspections(self.store)
        inspections.open(self.handle.owner, self.session.id, reason, live=live)
        if not live:
            self.failure = self.failure or Failure(
                "inspection_unsupported_or_not_live",
                "Manual input is unsupported or ownership ended.",
            )
            self._update_attempt(replace(self.attempt, completion=CompletionState.AMBIGUOUS))
            return
        if self.attempt.state is AttemptState.WAITING_FOR_INSPECTION:
            return
        if self.attempt.pending_input_id is not None:
            request = self.store.inputs.get(self.attempt.pending_input_id)
            owner = request.input_owner_id or self.cleanup_owner
            if request.input_owner_id is None:
                self.store.inputs.claim(request.id, owner, at=_now())
            self.store.inputs.resolve(request.id, owner, InputStatus.DECLINED, at=_now())
        self._update_attempt(self.attempt.transition(AttemptState.WAITING_FOR_INSPECTION))
        self.task = self.store.tasks.transition(
            self.task, TaskState.WAITING_FOR_INSPECTION, at=_now()
        )
        # Ambiguity alone never pauses the active clock.
        if self.clock.waiting_request_id is not None:
            now = time.monotonic()
            self.clock = replace(
                self.clock, last_observed=now, active_since=now, waiting_request_id=None
            )

    def _resume_inspection(self, decision: str, cursor: int | None = None) -> None:
        inspections = Inspections(self.store)
        request = inspections.current(self.session.id)
        if request is None:
            raise ValueError("inspection no longer current")
        inspections.resolve(
            request, decision, cursor if cursor is not None else inspections.cursor(self.session.id)
        )
        self._update_attempt(self.attempt.transition(AttemptState.RUNNING))
        self.task = self.store.tasks.transition(self.task, TaskState.RUNNING, at=_now())
        if self.clock.waiting_request_id is not None:
            now = time.monotonic()
            self.clock = replace(
                self.clock, last_observed=now, active_since=now, waiting_request_id=None
            )
        self._timing()

    def _inspect_command(self, command: _Inspect) -> None:
        assert self.transport is not None and self.adapter is not None
        inspections = Inspections(self.store)
        previous_clock = self.clock
        previous_completion_intent = self.manual_completion
        try:
            if (
                self.manual_mode is None
                or self.transport.returncode is not None
                or self.transport.closed
                or self.handle._cancel.is_set()
            ):
                raise ValueError("manual control is unsupported or no longer live")
            self.request.profile.capabilities.require(Capability.LIVE_INPUT)
            with self.store.db.transaction():
                request = inspections.active(command.request_id, self.handle.owner, self.session.id)
                inspections.inspected(request, command.operator, command.cursor)
                if self.manual_mode.staged_completion:
                    latest = self.store.db.connection.execute(
                        "SELECT coalesce(max(id),0) FROM events WHERE session_id=? "
                        "AND kind='manual_control_observed'",
                        (str(self.session.id),),
                    ).fetchone()[0]
                    if command.cursor < latest or self.manual_control is None:
                        raise ValueError("terminal view changed after inspection")
                if command.action == "input":
                    assert command.response is not None
                    if (
                        self.manual_mode.staged_completion
                        and command.response.content == "exit"
                        and not self.manual_completion
                    ):
                        raise ValueError("confirm completion separately before requesting exit")
                    data = self.adapter.encode_input(command.response)
                    if not isinstance(data, bytes) or not 0 < len(data) <= 4096:
                        raise ValueError("invalid bounded input framing")
                    self.store.db.connection.execute(
                        "INSERT INTO input_deliveries VALUES (?,?,?,'started')",
                        (str(request.id), str(self.session.id), str(command.operator)),
                    )
                    self._observe(
                        Diagnostic(
                            "manual_delivery_started",
                            "Consumption cannot be acknowledged; never replay.",
                        )
                    )
                elif command.action == "wait":
                    if self.manual_mode.staged_completion and not (
                        self.manual_control and self.manual_control.actions
                    ):
                        raise ValueError("unknown terminal state cannot pause active execution")
                    # Explicit inspection confirms a supported wait; silence cannot do this.
                    if self.clock.active_since is not None:
                        now = time.monotonic()
                        self.clock = replace(
                            self.clock,
                            elapsed=self.clock.seconds(now),
                            last_observed=now,
                            active_since=None,
                            waiting_request_id=request.id,
                        )
                    self.store.db.connection.execute(
                        "UPDATE inspection_requests SET decision='wait',inspected_cursor=?, "
                        "decision_owner_id=? WHERE id=?",
                        (command.cursor, str(command.operator), str(request.id)),
                    )
                    inspections.event(request, "inspection_wait_confirmed", operator=True)
                    self._timing()
                else:
                    if command.action == "confirm_completion":
                        if not self.manual_mode.completion_confirmation:
                            raise ValueError("manual completion is unsupported")
                        if self.manual_mode.staged_completion:
                            if (
                                self.manual_control is None
                                or self.manual_control.stage != "idle"
                                or self.attempt.submission is not SubmissionState.SUBMITTED
                                or self.failure is not None
                            ):
                                raise ValueError(
                                    "completion intent requires an inspected idle turn"
                                )
                            self.store.db.connection.execute(
                                "UPDATE inspection_requests SET decision='confirm_completion', "
                                "inspected_cursor=?,decision_owner_id=? WHERE id=?",
                                (command.cursor, str(command.operator), str(request.id)),
                            )
                            self.store.events.append(
                                Observation(
                                    EventScope.for_attempt(self.handle.owner, self.session.id),
                                    Diagnostic(
                                        "manual_completion_intent",
                                        json.dumps(
                                            {
                                                "request_id": str(request.id),
                                                "operator_id": str(command.operator),
                                                "cursor": command.cursor,
                                            }
                                        ),
                                    ),
                                    _now(),
                                    EventSource.OPERATOR,
                                )
                            )
                            self.manual_completion = True
                    if not (
                        self.manual_mode.staged_completion
                        and command.action == "confirm_completion"
                    ):
                        self._resume_inspection(command.action, command.cursor)
                        self.manual_completion = command.action == "confirm_completion"
                        # Continuing clears ambiguity, never establishes completion.
                        self._update_attempt(
                            replace(self.attempt, completion=CompletionState.NOT_OBSERVED)
                        )
            if command.action == "input":
                if self.manual_mode.staged_completion and self.clock.waiting_request_id is not None:
                    now = time.monotonic()
                    self.clock = replace(
                        self.clock, last_observed=now, active_since=now, waiting_request_id=None
                    )
                    self._timing()
                if (
                    self.manual_mode.staged_completion
                    and command.response
                    and command.response.content == "exit"
                ):
                    self.finishing = True
                self.transport.deadline = self._io_deadline()
                try:
                    self.transport.send(data)
                finally:
                    self.store.db.connection.execute(
                        "UPDATE input_deliveries SET state='uncertain' WHERE request_id=?",
                        (str(command.request_id),),
                    )
                    self._observe(
                        Diagnostic(
                            "manual_delivery_uncertain",
                            "Write attempted; client consumption is unknown.",
                        )
                    )
            command.future.set_result(None)
        except Exception:
            command.future.set_exception(
                BackendError("inspection action rejected or delivery uncertain")
            )
            self.clock = previous_clock
            self.manual_completion = previous_completion_intent
            self._reload()
        self.handle._notify()

    def _cancel_acknowledged(self) -> None:
        if self.handle._cancel.is_set() and not self.handle._cancel_ack.done():
            self._observe(Diagnostic("cancellation_requested", self.handle._reason))
            self.handle._cancel_ack.set_result(None)
            self.handle._notify()

    def _terminate(self, *, ambiguous: bool = False) -> None:
        if self.terminal:
            return
        cancelled = self.handle._cancel.is_set()
        if not cancelled and self.failure is None:
            return
        target = (
            AttemptState.CANCELLED
            if cancelled
            else (
                AttemptState.INTERRUPTED
                if self.failure is not None and self.failure.effects_uncertain
                else AttemptState.FAILED
            )
        )
        with self.store.db.transaction():
            Inspections(self.store).close(self.session.id)
            if self.attempt.pending_input_id is not None:
                self.store.inputs.cancel_for_cleanup(
                    self.attempt.pending_input_id, self.cleanup_owner, at=_now()
                )
            self._update_attempt(
                replace(
                    self.attempt.transition(target),
                    completion=CompletionState.AMBIGUOUS
                    if ambiguous or cancelled
                    else self.attempt.completion,
                )
            )
            self.task = self.store.tasks.get(self.task.id)
            if not (
                self.request.dispatch_id is not None
                and not cancelled
                and proven_startup_failure(self.attempt.submission, self.failure)
            ) and self.task.state in (
                TaskState.RUNNING,
                TaskState.WAITING_FOR_INPUT,
                TaskState.WAITING_FOR_INSPECTION,
            ):
                self.task = self.store.tasks.transition(
                    self.task, TaskState(target.value), at=_now()
                )
            if not self.store.db.connection.execute(
                "SELECT 1 FROM coordinators WHERE run_id=?", (str(self.run_record.id),)
            ).fetchone():
                self.run_record = self.store.runs.transition(
                    self.run_record, RunState(target.value), at=_now()
                )
        self.terminal = True
        self.handle._notify()

    def _output(self, *, force: bool = False) -> None:
        transport = self.transport
        if transport is None or transport.raw is None:
            return
        if transport.capture_failed and not self.capture_failure_reported:
            self.capture_failure_reported = True
            self.failure = self.failure or Failure(
                "transcript_capture_failed", "Transcript retention is incomplete."
            )
            self.aborting = True
            self._observe(
                Diagnostic("transcript_capture_failed", "Transcript retention is incomplete.")
            )
        changed = (
            transport.captured > self.output_offset or transport.truncated != self.output_truncated
        )
        if not changed:
            return
        if not force and (
            self.output_events >= 4096
            or (
                transport.captured - self.output_offset < 65536
                and transport.truncated == self.output_truncated
                and time.monotonic() - self.last_output < 0.5
            )
        ):
            return
        path = str((transport.config.output_dir / "raw.bin").relative_to(self.store.db.paths.root))
        self._observe(
            OutputRecorded(
                path,
                self.output_offset,
                transport.captured - self.output_offset,
                transport.truncated,
            )
        )
        self.output_offset = transport.captured
        self.output_truncated = transport.truncated
        self.last_output = time.monotonic()
        self.output_events += 1

    def _finish(self) -> AttemptResult:
        self._cancel_acknowledged()
        if self.aborting or self.handle._cancel.is_set():
            self._terminate(ambiguous=True)
        if self.boundary is not None:
            self.boundary_closed = self.boundary.close()
        if self.transport is not None:
            try:
                self.transport.close()
            except Exception:
                self.failure = self.failure or Failure(
                    "cleanup_error", "Transport cleanup reported an error."
                )
        self._refresh_process()
        if (
            self.transport is not None
            and self.transport.process is not None
            and not self.transport.output_eof
        ):
            self.failure = self.failure or Failure(
                "output_drain_incomplete",
                "PTY output was not fully drained before descriptor closure.",
            )
            self._update_attempt(replace(self.attempt, completion=CompletionState.AMBIGUOUS))
        if self.transport is None:
            current = self.session.transition(ProcessState.LOST)
            self.store.sessions.update(self.session, current, at=_now())
            self.session = current
        try:
            self._apply()
            if self.prepared and not self.adapter_broken:
                assert self.adapter is not None
                self._enqueue(self.adapter.feed(b"", observed_at=_now(), eof=True))
                self._apply()
        except Exception:
            self._reload()
            self._update_attempt(replace(self.attempt, completion=CompletionState.AMBIGUOUS))
            self.failure = self.failure or Failure(
                "adapter_error", "Final client evidence is uncertain."
            )
        self.handle._seal()
        self._cancel_acknowledged()
        if self.handle._cancel.is_set():
            self.failure = Failure(
                "cancelled",
                "Cancellation requested; partial effects may remain.",
                self.spawn_attempted,
            )
        if self.inflight is not None:
            self.store.db.connection.execute(
                "UPDATE input_deliveries SET state='uncertain' WHERE request_id=? "
                "AND state='started'",
                (str(self.inflight.response.request_id),),
            )
            self.failure = self.failure or Failure(
                "input_delivery_uncertain", "Client did not confirm response delivery."
            )
        transport = self.transport
        descriptors_closed = transport is None or (
            transport.closed
            and all(
                getattr(transport, name) == -1 for name in ("master", "status_fd", "control_fd")
            )
            and all(
                stream is None or stream.closed
                for stream in (transport.raw, transport.display, transport.history)
            )
            and transport.selector.get_map() is None
        )
        group_absent = (
            transport is None or transport.owned_group is None or transport.owned_group.absent()
        )
        no_process = transport is None or transport.process is None or transport.launch_failed
        direct_reaped = no_process or (transport is not None and transport.returncode is not None)
        tools_verified = (
            self.boundary_closed
            if self.boundary is not None
            else no_process or self.request.profile.capabilities.forced_cleanup is Support.SUPPORTED
        )

        cleanup = CleanupObserved(
            group_absent, descriptors_closed, tools_verified and direct_reaped
        )
        if not cleanup.confirmed:
            self.failure = self.failure or Failure(
                "cleanup_uncertain",
                "Owned tool cleanup is unverified; replacement execution is blocked.",
            )
        if (
            self.manual_completion
            and cleanup.confirmed
            and self.failure is None
            and self.session.state is ProcessState.EXITED
            and self.session.exit_code == 0
        ):
            if self.manual_mode and self.manual_mode.staged_completion:
                request = Inspections(self.store).current(self.session.id)
                if request is not None:
                    self._resume_inspection("confirm_completion")
            self._update_attempt(replace(self.attempt, completion=CompletionState.CONFIRMED))
        if self.failure is None and (
            self.attempt.submission is not SubmissionState.SUBMITTED
            or self.attempt.completion is not CompletionState.CONFIRMED
            or self.session.state is not ProcessState.EXITED
            or self.session.exit_code != 0
        ):
            self.failure = Failure(
                "execution_incomplete",
                "Execution ended without sufficient completion/process evidence.",
                self.spawn_attempted,
            )
        if self.attempt.state is AttemptState.WAITING_FOR_INSPECTION and self.failure is None:
            self.failure = Failure("inspection_unresolved", "Client exited during inspection.")
        self._output(force=True)
        self._terminate()
        self.clock = self.clock.stop(time.monotonic())
        result = AttemptResult(
            self.handle.owner,
            self.attempt.submission,
            self.attempt.completion,
            self.session.state,
            self.session.exit_code,
            usage=self.usage,
            failure=self.failure,
        )
        with self.store.db.transaction():
            self._timing()
            self._update_attempt(replace(self.attempt, result=result))
            self._observe(cleanup)
            self._observe(
                Diagnostic(
                    "execution_collected",
                    "Evidence collected; artifacts/checks await independent validation.",
                )
            )
        self.handle.cleanup_confirmed = cleanup.confirmed
        self.handle._notify()
        return result

    def _reject_inputs(self) -> None:
        if self.inflight is not None:
            if not self.inflight.future.done():
                self.inflight.future.set_exception(
                    BackendError("input delivery ended without confirmed resumption")
                )
            self.inflight = None
        while not self.handle._commands.empty():
            command = self.handle._commands.get_nowait()
            command.future.set_exception(BackendError("execution no longer accepts input"))
