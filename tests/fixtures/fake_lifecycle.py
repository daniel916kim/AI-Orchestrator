"""Synchronous integration driver for fixtures only, not a production backend."""

import sys
import time
from collections import deque
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from uuid import uuid4

from ai_orchestrator.adapters.base import ClientAdapter, validate_adapter_observations
from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import (
    ArtifactRecorded,
    CompletionObserved,
    Diagnostic,
    EventScope,
    EventSource,
    InputRequested,
    Observation,
    OutputRecorded,
    SubmissionObserved,
)
from ai_orchestrator.domain.models import (
    Artifact,
    Attempt,
    AttemptRef,
    AttemptResult,
    Capability,
    CheckResult,
    CheckStatus,
    CompletionCriteria,
    Failure,
    InputRequest,
    InputStatus,
    Run,
    Session,
    Task,
    Workspace,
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
from ai_orchestrator.transport.pty import PtyConfig, PtyTimeout, PtyTransport

from .fake_adapter import VERSION, FakeAdapter


def now() -> datetime:
    return datetime.now(UTC)


class FakeLifecycle:
    """Glue for exercising Step 1–5 contracts with the real shared transport.

    There is exactly one launch and no retry/recovery/scheduling behavior here.
    Tests provide input explicitly; only fixture framing ACKs are automatic.
    """

    def __init__(
        self, root: Path, scenario: str, *, cap: int = 1024 * 1024, timeout: float = 5
    ) -> None:
        self.config = AppConfig.from_mapping(
            {
                "state_dir": "state",
                "limits": {
                    "active_seconds_per_task": timeout,
                    "transcript_bytes_per_session": cap,
                },
                "clients": [
                    {
                        "id": str(uuid4()),
                        "name": "fixture",
                        "executable": sys.executable,
                        "tested_versions": [VERSION],
                        "sandbox": "workspace-write",
                        "capabilities": {"completion": "supported", "live_input": "supported"},
                    }
                ],
            },
            base_dir=root,
        )
        self.db = Database(self.config.state_dir)
        self.store = Store(self.db)
        self.profile = self.config.select_client("fixture")
        self.run = Run(uuid4(), "fixture integration", self.config.limits, now())
        self.task = Task(
            uuid4(), self.run.id, "café task", CompletionCriteria(("result.txt",), ("content",))
        )
        self.ref = AttemptRef(self.run.id, self.task.id, uuid4())
        self.workspace = Workspace(
            uuid4(), self.ref, self.db.paths.directory(f"workspaces/{self.ref.attempt_id}")
        )
        self.attempt = Attempt(self.ref, self.profile.id, self.workspace.id, self.task.criteria)
        self.session = Session(uuid4(), self.ref, self.config.terminal)
        self.store.runs.add(self.run)
        self.store.profiles.add(self.profile)
        self.store.tasks.add_many((self.task,), at=now())
        self.store.attempts.create(self.attempt, self.workspace, self.session, at=now())
        self.task = self.store.tasks.transition(self.task, TaskState.READY, at=now())
        self.request = ExecutionRequest(
            self.task, self.attempt, self.workspace, self.session, self.profile, VERSION
        )
        self.adapter = FakeAdapter(scenario)
        self.contract: ClientAdapter = self.adapter
        self.invocation = self.contract.prepare(self.request)
        self.pending: deque[Observation] = deque()
        self.transport = PtyTransport(
            PtyConfig.from_invocation(
                self.invocation,
                self.db.paths.directory("transcripts") / str(self.session.id),
                timeout=timeout,
                grace=0.2,
                transcript_cap=cap,
            ),
            on_output=self._receive,
        )
        self.clock = ActiveClock.start(self.ref, time.monotonic())
        self.operator_id = uuid4()
        self.response: UserInput | None = None
        self.artifact: Artifact | None = None
        self.result: AttemptResult | None = None
        self.submission_attempted = False
        self.launch_count = 0
        self.diagnostics: set[str] = set()
        self.cancelled = False

    def __enter__(self) -> "FakeLifecycle":
        try:
            self.run = self.store.runs.transition(self.run, RunState.RUNNING, at=now())
            self.task = self.store.tasks.transition(self.task, TaskState.RUNNING, at=now())
            self._attempt(self.attempt.transition(AttemptState.STARTING))
            self._session(self.session.transition(ProcessState.STARTING))
            self.launch_count += 1
            self.transport.__enter__()
            return self
        except BaseException:
            try:
                self.transport.close()
            finally:
                self.db.close()
            raise

    def _attempt(self, current: Attempt) -> None:
        self.store.attempts.update(self.attempt, current, at=now())
        self.attempt = current

    def _session(self, current: Session) -> None:
        self.store.sessions.update(self.session, current, at=now())
        self.session = current

    def _receive(self, data: bytes) -> None:
        observations = self.contract.feed(data, observed_at=now())
        validate_adapter_observations(self.request, observations)
        self.pending.extend(observations)

    def _refresh_process(self) -> None:
        if self.transport.client_pid is not None and self.session.state is ProcessState.STARTING:
            self._session(
                self.session.transition(
                    ProcessState.RUNNING, process=self.transport.client_identity()
                )
            )
        if self.transport.closed:
            if self.transport.returncode is not None:
                if self.session.state in (ProcessState.STARTING, ProcessState.RUNNING):
                    self._session(
                        self.session.transition(
                            ProcessState.EXITED, exit_code=self.transport.returncode
                        )
                    )
            elif self.session.state in (ProcessState.STARTING, ProcessState.RUNNING):
                self._session(self.session.transition(ProcessState.LOST))

    def _apply(self) -> None:
        while self.pending:
            observation = self.pending.popleft()
            payload = observation.payload
            if isinstance(payload, InputRequested):
                request = InputRequest(
                    payload.request_id,
                    self.ref,
                    payload.kind,
                    "Fixture requests controlled input",
                    observation.observed_at,
                    confirmed=payload.confirmed,
                )
                with self.db.transaction():
                    self.attempt = self.store.inputs.open(request, source=observation.source)
                    self.task = self.store.tasks.transition(
                        self.task, TaskState.WAITING_FOR_INPUT, at=now()
                    )
                if request.confirmed:
                    self.clock = self.clock.pause_for_input(request, time.monotonic())
            elif isinstance(payload, ArtifactRecorded):
                if self.artifact is not None:
                    raise ValueError("duplicate fixture artifact")
                self.artifact = Artifact(payload.artifact_id, self.ref, "result.txt")
                self.store.artifacts.add(self.artifact, at=observation.observed_at)
            else:
                self.store.events.append(observation)
                if isinstance(payload, SubmissionObserved):
                    current = self.attempt.transition(AttemptState.RUNNING)
                    self._attempt(replace(current, submission=payload.state))
                elif isinstance(payload, CompletionObserved):
                    if self.attempt.completion != payload.state:
                        self._attempt(replace(self.attempt, completion=payload.state))
                elif isinstance(payload, Diagnostic):
                    self.diagnostics.add(payload.code)
                    if payload.code == "fixture_resumed":
                        self._resumed()

    def _resumed(self) -> None:
        if self.response is None:
            raise ValueError("fixture resumed without a matching controlled response")
        with self.db.transaction():
            resolved = self.store.inputs.resolve(
                self.response.request_id,
                self.response.input_owner_id,
                InputStatus.RESPONDED,
                at=now(),
            )
            self._attempt(self.attempt.resume(resolved))
            self.task = self.store.tasks.transition(self.task, TaskState.RUNNING, at=now())
        if self.clock.waiting_request_id is not None:
            self.clock = self.clock.resume(resolved, time.monotonic())
        self.response = None

    def pump(self) -> None:
        if self.result is not None:
            raise ValueError("attempt has been finalized")
        self.transport.pump(0.05)
        self._refresh_process()
        self._apply()
        if (
            self.adapter.ready
            and not self.submission_attempted
            and self.session.state is ProcessState.RUNNING
        ):
            # A write may have effects before an exception/acknowledgement.
            self.submission_attempted = True
            self._attempt(replace(self.attempt, submission=SubmissionState.UNKNOWN))
            self.transport.send(f"TASK {self.task.brief}\n".encode(), submission=True)
        for control in self.adapter.take_controls():
            self.transport.send(control)

    def until(self, code: str) -> None:
        while code not in self.diagnostics:
            if self.transport.returncode is not None:
                raise ValueError("client exited before the expected fixture event")
            self.pump()

    def reply(self, content: str) -> None:
        if self.response is not None or self.attempt.pending_input_id is None:
            raise ValueError("no unclaimed response slot")
        self.profile.capabilities.require(Capability.LIVE_INPUT)
        response = UserInput(self.attempt.pending_input_id, self.ref, self.operator_id, content)
        data = self.contract.encode_input(response)
        claimed = self.store.inputs.claim(response.request_id, self.operator_id, at=now())
        response.validate_for(claimed, self.profile)
        self.response = response
        self.transport.send(data)

    def collect_result(self) -> AttemptResult:
        if self.result is not None:
            return self.result
        try:
            while self.transport.returncode is None and not self.transport.launch_failed:
                self.pump()
        except PtyTimeout:
            self.diagnostics.add("driver_deadline")
        return self._finish()

    def cancel(self) -> AttemptResult:
        if self.result is not None:
            raise ValueError("attempt has been finalized")
        self.cancelled = True
        return self._finish()

    def _finish(self) -> AttemptResult:
        self.transport.close()
        self._refresh_process()
        self._apply()
        eof = self.contract.feed(b"", observed_at=now(), eof=True)
        validate_adapter_observations(self.request, eof)
        self.pending.extend(eof)
        self._apply()
        raw = self.transport.config.output_dir / "raw.bin"
        self.store.events.append(
            Observation(
                EventScope.for_attempt(self.ref, self.session.id),
                OutputRecorded(
                    str(raw.relative_to(self.db.paths.root)),
                    0,
                    self.transport.captured,
                    self.transport.truncated,
                ),
                now(),
                EventSource.ENGINE,
            )
        )
        valid_content = (self.workspace.path / "result.txt").is_file() and (
            self.workspace.path / "result.txt"
        ).read_bytes() == f"Result: {self.task.brief}\n".encode()
        if valid_content and self.artifact is not None:
            self.artifact = self.store.artifacts.mark_verified(self.artifact, at=now())
        checks = (
            CheckResult("content", CheckStatus.PASSED if valid_content else CheckStatus.FAILED),
        )
        result = AttemptResult(
            self.ref,
            self.attempt.submission,
            self.attempt.completion,
            self.session.state,
            self.session.exit_code,
            self.invocation.requires_process_exit,
            () if self.artifact is None else (self.artifact,),
            checks,
        )
        success = not self.cancelled
        try:
            result.validate_success(self.task.criteria)
        except ValueError:
            success = False
        state = (
            AttemptState.SUCCEEDED
            if success
            else AttemptState.CANCELLED
            if self.cancelled
            else AttemptState.INTERRUPTED
            if result.submission is not SubmissionState.NOT_SUBMITTED
            and result.completion is not CompletionState.CONFIRMED
            else AttemptState.FAILED
        )
        if not success:
            result = replace(
                result,
                failure=Failure(
                    state.value,
                    "Fixture attempt was not accepted",
                    result.submission is not SubmissionState.NOT_SUBMITTED,
                ),
            )
        with self.db.transaction():
            if self.attempt.pending_input_id is not None:
                request = self.store.inputs.get(self.attempt.pending_input_id)
                owner = request.input_owner_id or self.operator_id
                if request.input_owner_id is None:
                    self.store.inputs.claim(request.id, owner, at=now())
                self.store.inputs.resolve(request.id, owner, InputStatus.CANCELLED, at=now())
            current = (
                self.attempt.accept_result(result)
                if success
                else replace(self.attempt.transition(state), result=result)
            )
            self._attempt(current)
            self.task = (
                self.store.tasks.accept(self.task, self.ref.attempt_id, at=now())
                if success
                else self.store.tasks.transition(self.task, TaskState(state.value), at=now())
            )
            self.run = self.store.runs.transition(self.run, RunState(state.value), at=now())
        self.clock = self.clock.stop(time.monotonic())
        self.response = None
        self.result = result
        return result

    def __exit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            if self.result is None:
                self.cancel()
        finally:
            try:
                self.transport.close()
            finally:
                self.db.close()
