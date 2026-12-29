"""Real PTYs and deterministic fake clients through the production async backend."""

import asyncio
import json
import os
import sqlite3
import sys
import tempfile
import threading
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch
from uuid import uuid4

from fixtures.backend_adapter import BackendFakeAdapter, ManualFixtureAdapter
from fixtures.fake_adapter import VERSION
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.adapters.base import ClientAdapter, Invocation, ManualInputMode
from ai_orchestrator.adapters.codex import CodexAdapter
from ai_orchestrator.adapters.codex_linux import LinuxCodexAdapter
from ai_orchestrator.adapters.codex_profile import (
    OBSERVED_CAPABILITIES,
    TESTED_VERSION,
    CodexRequirements,
)
from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.events import (
    CleanupObserved,
    ClientFailureObserved,
    ClientSessionObserved,
    CompletionObserved,
    Diagnostic,
    Event,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    InputRequested,
    Observation,
    OutputRecorded,
    Payload,
)
from ai_orchestrator.domain.models import (
    Attempt,
    AttemptRef,
    AttemptResult,
    Capabilities,
    ClientProfile,
    CompletionCriteria,
    ContainerSettings,
    Failure,
    InputStatus,
    Run,
    RunLimits,
    SandboxMode,
    Session,
    Support,
    Task,
    Workspace,
)
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    SubmissionState,
    TaskState,
)
from ai_orchestrator.execution import ExecutionBackend, ExecutionHandle, ExecutionRequest, UserInput
from ai_orchestrator.orchestration.backend import (
    BackendBusy,
    BackendError,
    BackendOptions,
    PtyExecutionBackend,
    PtyExecutionHandle,
)
from ai_orchestrator.orchestration.inspection import InspectionRequest, Inspections
from ai_orchestrator.orchestration.submission import TaskSpec
from ai_orchestrator.orchestration.workspaces import write_private_json
from ai_orchestrator.storage.database import SCHEMA_VERSION, Database
from ai_orchestrator.storage.repositories import EventRepository, Store
from ai_orchestrator.transport.container import ContainerScope
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport
from ai_orchestrator.transport.transcripts import Retention, manifest


class ReadyManualAdapter(BackendFakeAdapter):
    """A trusted synthetic readiness handshake separate from delayed submission."""

    def __init__(
        self,
        *,
        confirms_startup: bool = True,
        silent: bool = False,
        submit_delay: float | None = None,
    ) -> None:
        super().__init__("hang")
        self.confirms_startup, self.silent, self.submit_delay = (
            confirms_startup,
            silent,
            submit_delay,
        )

    def prepare(self, request: ExecutionRequest) -> Invocation:
        invocation = super().prepare(request)
        program = f"""
import json, time
def emit(event):
    print(json.dumps({{'event': event}}), flush=True)
if not {self.silent!r}:
    emit('ready')
submit_delay = {self.submit_delay!r}
if submit_delay is not None:
    time.sleep(submit_delay)
    emit('submitted'); emit('hanging')
time.sleep(30)
"""
        return replace(
            invocation,
            arguments=("-u", "-c", program),
            manual_input=ManualInputMode(True, True, self.confirms_startup),
        )

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]:
        observations = super().feed(data, observed_at=observed_at, eof=eof)
        if any(
            isinstance(o.payload, Diagnostic) and o.payload.code == "fixture_ready"
            for o in observations
        ):
            assert self.request is not None
            observations = (
                *observations,
                self._observation(ClientSessionObserved(str(self.request.session.id)), observed_at),
            )
        return observations


class BackendTests(IsolatedAsyncioTestCase):
    async def test_cancel_after_version_probe_prevents_boundary_preparation(self) -> None:
        entered, release = threading.Event(), threading.Event()

        class Boundary(ContainerScope):
            exit_code = None

            def __init__(self) -> None:
                self.prepared = False

            def verify_version(self, expected: str, workspace: Path) -> None:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("probe barrier expired")

            def prepare(self, invocation: Invocation) -> Invocation:
                self.prepared = True
                return invocation

            def close(self) -> bool:
                return True

        scope = Boundary()
        profile = replace(
            self.profile,
            id=uuid4(),
            container=ContainerSettings(
                "sha256:" + "a" * 64, Path("/engine.sock"), str(self.profile.executable)
            ),
        )
        backend = PtyExecutionBackend(
            self.store,
            options=self.options,
            adapter_factory=lambda request: BackendFakeAdapter("complete"),
            boundary_factory=lambda request, store: scope,
        )
        self.addAsyncCleanup(backend.aclose)
        handle = await backend.start(self.request(profile=profile))
        cancellation: asyncio.Task[None] | None = None
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 5))
            cancellation = asyncio.create_task(handle.cancel("probe cancellation"))
            while not handle._cancel.is_set():
                await asyncio.sleep(0)
        finally:
            release.set()
        assert cancellation is not None
        await asyncio.wait_for(cancellation, 5)
        result = await self.result(handle)
        self.assertFalse(scope.prepared)
        self.assertEqual(result.submission, SubmissionState.NOT_SUBMITTED)
        self.assertTrue(handle.cleanup_confirmed)

    async def test_staged_completion_ack_requires_committed_intent(self) -> None:
        from fixtures.backend_adapter import StagedManualFixture

        handle = await self.backend(factory=lambda r: StagedManualFixture()).start(self.request())
        await self.wait_code(handle, "inspection_opened")
        inspections = Inspections(self.store)
        request = inspections.current(handle.session_id)
        assert request is not None
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        await handle.submit_manual_input(
            UserInput(request.id, handle.owner, owner, "approve-once"),
            cursor=request.evidence_cursor,
        )
        async with asyncio.timeout(3):
            while (idle := inspections.current(handle.session_id)) is None or idle.id == request.id:
                await asyncio.sleep(0.01)
        await handle.claim_inspection(idle.id, owner)
        transaction = Database.transaction

        @contextmanager
        def fail_commit(database: Database) -> Iterator[sqlite3.Connection]:
            nested = database.connection.in_transaction
            with transaction(database) as connection:
                yield connection
                if (
                    not nested
                    and connection.execute(
                        "SELECT count(*) FROM events WHERE kind='diagnostic' "
                        "AND json_extract(payload,'$.code')='manual_completion_intent'"
                    ).fetchone()[0]
                ):
                    raise sqlite3.OperationalError("injected completion commit failure")

        with patch.object(Database, "transaction", fail_commit):
            with self.assertRaises(BackendError):
                await handle.inspect(
                    idle.id, owner, cursor=idle.evidence_cursor, action="confirm_completion"
                )
        self.assertEqual(
            self.db.connection.execute(
                "SELECT count(*) FROM events WHERE kind='diagnostic' "
                "AND json_extract(payload,'$.code')='manual_completion_intent'"
            ).fetchone()[0],
            0,
        )
        with self.assertRaises(BackendError):
            await handle.submit_manual_input(
                UserInput(idle.id, handle.owner, owner, "exit"), cursor=idle.evidence_cursor
            )
        await handle.cancel("fixture completion failure cleanup")
        result = await self.result(handle)
        self.assertNotEqual(result.completion, CompletionState.CONFIRMED)
        self.assertTrue(handle.cleanup_confirmed)

    async def test_staged_denial_cannot_be_overridden_by_manual_completion(self) -> None:
        from fixtures.backend_adapter import StagedManualFixture

        from ai_orchestrator.domain.events import ManualControlObserved
        from ai_orchestrator.orchestration.inspection import Inspections

        class Denied(StagedManualFixture):
            def feed(
                self, data: bytes, *, observed_at: datetime, eof: bool = False
            ) -> tuple[Observation, ...]:
                seen = super().feed(data, observed_at=observed_at, eof=eof)
                if any(
                    isinstance(o.payload, ManualControlObserved) and o.payload.stage == "idle"
                    for o in seen
                ):
                    seen += (
                        self._observation(
                            ClientFailureObserved(Failure("permission_denied", "Denied tool.")),
                            observed_at,
                        ),
                    )
                return seen

        handle = await self.backend(factory=lambda r: Denied()).start(self.request())
        await self.wait_code(handle, "inspection_opened")
        inspections = Inspections(self.store)
        request = inspections.current(handle.session_id)
        assert request is not None
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        await handle.submit_manual_input(
            UserInput(request.id, handle.owner, owner, "approve-once"),
            cursor=request.evidence_cursor,
        )
        result = await self.result(handle)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "permission_denied")
        self.assertNotEqual(result.completion, CompletionState.CONFIRMED)
        self.assertTrue(handle.cleanup_confirmed)

    async def test_staged_uncertain_write_does_not_keep_a_confirmed_wait_paused(self) -> None:
        from fixtures.backend_adapter import StagedManualFixture

        from ai_orchestrator.orchestration.inspection import Inspections

        class NoProgress(StagedManualFixture):
            def prepare(self, request: ExecutionRequest) -> Invocation:
                invocation = super().prepare(request)
                program = invocation.arguments[-1].replace(
                    "input(); emit('answer')\ninput()", "input(); __import__('time').sleep(30)"
                )
                return replace(invocation, arguments=("-u", "-c", program))

        handle = await self.backend(factory=lambda r: NoProgress()).start(self.request(seconds=0.5))
        await self.wait_code(handle, "inspection_opened")
        inspections = Inspections(self.store)
        request = inspections.current(handle.session_id)
        assert request is not None
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        await handle.inspect(request.id, owner, cursor=request.evidence_cursor, action="wait")
        await handle.submit_manual_input(
            UserInput(request.id, handle.owner, owner, "approve-once"),
            cursor=request.evidence_cursor,
        )
        result = await self.result(handle)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "active_deadline")
        self.assertTrue(handle.cleanup_confirmed)

    async def test_staged_manual_completion_wait_rotation_and_exact_claims(self) -> None:
        from fixtures.backend_adapter import StagedManualFixture

        from ai_orchestrator.orchestration.inspection import Inspections

        handle = await self.backend(factory=lambda r: StagedManualFixture()).start(self.request())
        await self.wait_code(handle, "inspection_opened")
        inspections = Inspections(self.store)
        request = inspections.current(handle.session_id)
        assert request is not None
        operator = uuid4()
        await handle.claim_inspection(request.id, operator)
        with self.assertRaises(BackendError):
            await handle.inspect(
                request.id, operator, cursor=request.evidence_cursor, action="confirm_completion"
            )
        await handle.inspect(request.id, operator, cursor=request.evidence_cursor, action="wait")
        await handle.submit_manual_input(
            UserInput(request.id, handle.owner, operator, "approve-once"),
            cursor=request.evidence_cursor,
        )
        async with asyncio.timeout(3):
            while (
                next_request := inspections.current(handle.session_id)
            ) is None or next_request.id == request.id:
                await asyncio.sleep(0.01)
        self.assertIsNone(next_request.owner_id)
        with self.assertRaises(ValueError):
            await handle.claim_inspection(request.id, operator)
        await handle.claim_inspection(next_request.id, operator)
        with self.assertRaises(BackendError):
            await handle.submit_manual_input(
                UserInput(next_request.id, handle.owner, operator, "exit"),
                cursor=next_request.evidence_cursor,
            )
        await handle.inspect(
            next_request.id,
            operator,
            cursor=next_request.evidence_cursor,
            action="confirm_completion",
        )
        self.assertEqual(inspections.current(handle.session_id).id, next_request.id)  # type: ignore[union-attr]
        await handle.submit_manual_input(
            UserInput(next_request.id, handle.owner, operator, "exit"),
            cursor=next_request.evidence_cursor,
        )
        result = await self.result(handle)
        self.assertIsNone(result.failure)
        self.assertEqual(result.completion, CompletionState.CONFIRMED)
        self.assertTrue(handle.cleanup_confirmed)
        self.assertEqual(inspections.get(next_request.id).status, "resolved")
        intent = self.db.connection.execute(
            "SELECT source,payload FROM events WHERE kind='diagnostic' "
            "AND json_extract(payload,'$.code')='manual_completion_intent'"
        ).fetchone()
        self.assertEqual(intent[0], "operator")
        self.assertEqual(
            json.loads(json.loads(intent[1])["message"]),
            {
                "request_id": str(next_request.id),
                "operator_id": str(operator),
                "cursor": next_request.evidence_cursor,
            },
        )
        deliveries = self.db.connection.execute("SELECT state FROM input_deliveries").fetchall()
        self.assertEqual([r[0] for r in deliveries], ["uncertain", "uncertain"])

    async def asyncSetUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.db = Database(self.root / "state")
        self.addCleanup(self.db.close)
        self.store = Store(self.db)
        self.profile = ClientProfile(
            uuid4(),
            "fixture",
            Path(sys.executable).resolve(),
            (VERSION,),
            Capabilities(
                completion=Support.SUPPORTED,
                live_input=Support.SUPPORTED,
                forced_cleanup=Support.SUPPORTED,
            ),
            SandboxMode.WORKSPACE_WRITE,
        )
        self.store.profiles.add(self.profile)
        self.adapters: list[BackendFakeAdapter] = []
        self.options = BackendOptions(
            startup_seconds=2, input_ack_seconds=0.3, io_seconds=0.3, grace_seconds=0.3
        )

    def request(
        self, *, seconds: float = 5, cap: int = 1024 * 1024, profile: ClientProfile | None = None
    ) -> ExecutionRequest:
        selected = profile or self.profile
        if selected.id != self.profile.id:
            self.store.profiles.add(selected)
        now = datetime.now(UTC)
        run = Run(uuid4(), "fixture coding task", RunLimits(2, seconds, cap), now)
        task = Task(uuid4(), run.id, "café task", CompletionCriteria(("result.txt",)))
        owner = AttemptRef(run.id, task.id, uuid4())
        workspace = Workspace(
            uuid4(), owner, self.db.paths.directory(f"workspaces/{owner.attempt_id}")
        )
        attempt = Attempt(owner, selected.id, workspace.id, task.criteria)
        session = Session(uuid4(), owner)
        self.store.runs.add(run)
        self.store.tasks.add_many((task,), at=now)
        self.store.attempts.create(attempt, workspace, session, at=now)
        task = self.store.tasks.transition(task, TaskState.READY, at=now)
        return ExecutionRequest(
            task, attempt, workspace, session, selected, selected.tested_versions[0]
        )

    def backend(
        self,
        scenario: str = "complete",
        *,
        options: BackendOptions | None = None,
        factory: Callable[[ExecutionRequest], ClientAdapter] | None = None,
    ) -> PtyExecutionBackend:
        def create(request: ExecutionRequest) -> ClientAdapter:
            adapter = BackendFakeAdapter(scenario)
            self.adapters.append(adapter)
            return adapter

        backend = PtyExecutionBackend(
            self.store, options=options or self.options, adapter_factory=factory or create
        )

        async def close() -> None:
            try:
                await backend.aclose()
            except BackendError:
                pass  # Failure-path tests inspect the original collect_result error.

        self.addAsyncCleanup(close)
        return backend

    async def wait_event(
        self, handle: PtyExecutionHandle, predicate: Callable[[Event], bool]
    ) -> Event:
        async def find() -> Event:
            async for event in handle.events():
                if predicate(event):
                    return event
            raise AssertionError("execution ended before expected event")

        return await asyncio.wait_for(find(), 4)

    async def wait_code(self, handle: PtyExecutionHandle, code: str) -> Event:
        return await self.wait_event(
            handle, lambda e: isinstance(e.payload, Diagnostic) and e.payload.code == code
        )

    async def result(self, handle: ExecutionHandle) -> AttemptResult:
        return await asyncio.wait_for(handle.collect_result(), 6)

    async def test_contract_collects_evidence_without_accepting_task_or_artifacts(self) -> None:
        backend: ExecutionBackend = self.backend()
        request = self.request()
        handle = await backend.start(request)
        result = await self.result(handle)
        evidence = self.db.paths.resolve(f"invocations/{handle.session_id}.json")
        saved = json.loads(evidence.read_text())
        self.assertEqual(saved["attempt_id"], str(handle.owner.attempt_id))
        self.assertEqual(saved["session_id"], str(handle.session_id))
        self.assertEqual(saved["executable"], str(request.profile.executable))
        self.assertEqual(saved["cwd"], str(request.workspace.path))
        self.assertEqual(saved["phase"], "prepared_before_spawn")
        self.assertEqual(evidence.stat().st_mode & 0o777, 0o600)
        self.assertIsNone(result.failure)
        self.assertEqual(result.completion, CompletionState.CONFIRMED)
        self.assertEqual(result.submission, SubmissionState.SUBMITTED)
        self.assertEqual(result.process_state, ProcessState.EXITED)
        self.assertEqual(result.exit_code, 0)
        self.assertEqual(result.artifacts, ())
        self.assertEqual(result.checks, ())
        self.assertEqual(self.store.tasks.get(request.task.id).state, TaskState.RUNNING)
        attempt = self.store.attempts.get(request.attempt.owner.attempt_id)
        self.assertEqual(attempt.state, AttemptState.RUNNING)
        self.assertEqual(attempt.result, result)
        with self.assertRaises(ValueError):
            result.validate_success(request.task.criteria)
        self.assertEqual(len(self.adapters), 1)

    async def test_replay_cursor_slow_subscriber_and_truncated_burst_do_not_block_capture(
        self,
    ) -> None:
        request = self.request(cap=128)
        handle = await self.backend("output-burst").start(request)
        slow = handle.events()
        first = await anext(slow)
        result = await self.result(handle)
        self.assertIsNone(result.failure)
        await slow.aclose()
        replay = [event async for event in handle.events(after_event_id=first.id)]
        self.assertTrue(replay)
        self.assertEqual(sorted(set(event.id for event in replay)), [event.id for event in replay])
        expected = self.store.events.list(
            request.task.run_id, attempt_id=handle.owner.attempt_id, after_id=first.id
        )
        self.assertEqual(tuple(replay), expected)
        output = [event.payload for event in replay if isinstance(event.payload, OutputRecorded)]
        self.assertTrue(any(item.truncated for item in output))
        self.assertLess(len(output), 10)
        self.assertLessEqual(
            manifest((self.db.paths.root / output[-1].path).parent)["retained_bytes"], 128
        )
        self.assertGreater(self.adapters[0].received_bytes, 256 * 1024)
        with Database(self.db.state_dir) as reopened:
            self.assertEqual(Store(reopened).attempts.get(handle.owner.attempt_id).result, result)

    async def test_capture_failure_fails_closed_and_preserves_owned_cleanup(self) -> None:
        def failed(writer: Retention, raw: bytes, display: str) -> None:
            writer.total += len(raw)
            writer.failure = True

        with patch.object(Retention, "append", failed):
            handle = await self.backend("persistent").start(self.request(cap=128))
            result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "transcript_capture_failed")
        self.assertTrue(handle.cleanup_confirmed)
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.INTERRUPTED
        )
        events = self.store.events.list(handle.owner.run_id)
        self.assertTrue(any(isinstance(e.payload, CleanupObserved) for e in events))

    async def test_one_thread_owns_adapter_transport_and_closure(self) -> None:
        transports: list[PtyTransport] = []
        identities: set[int] = set()

        class TrackingTransport(PtyTransport):
            def __enter__(self) -> "TrackingTransport":
                identities.add(threading.get_ident())
                super().__enter__()
                return self

            def pump(self, timeout: float = 0.1, *, cleanup: bool = False) -> bytes:
                identities.add(threading.get_ident())
                return super().pump(timeout, cleanup=cleanup)

            def close(self) -> None:
                identities.add(threading.get_ident())
                super().close()

        def create(
            config: PtyConfig, *, on_output: Callable[[bytes], None] | None = None
        ) -> PtyTransport:
            transport = TrackingTransport(config, on_output=on_output)
            transports.append(transport)
            return transport

        with patch("ai_orchestrator.orchestration.backend.PtyTransport", side_effect=create):
            handle = await self.backend().start(self.request())
            await self.result(handle)
        self.assertEqual(identities, {handle._thread.ident})
        self.assertNotIn(threading.get_ident(), identities)
        transport = transports[0]
        self.assertTrue(transport.closed)
        self.assertEqual(
            (transport.master, transport.status_fd, transport.control_fd), (-1, -1, -1)
        )
        self.assertTrue(
            all(
                s is not None and s.closed
                for s in (transport.raw, transport.display, transport.history)
            )
        )
        assert transport.process is not None
        self.assertIsNotNone(transport.process.poll())
        self.assertTrue(handle.cleanup_confirmed)

    async def test_cancel_acknowledges_before_slow_cleanup_and_does_not_block_event_loop(
        self,
    ) -> None:
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        original = PtyTransport.close

        def close(transport: PtyTransport) -> None:
            if not transport.closed:
                entered.set()
                release.wait(2)
            original(transport)

        with patch.object(PtyTransport, "close", close):
            handle = await self.backend("hang").start(self.request())
            await self.wait_code(handle, "fixture_hanging")
            await asyncio.wait_for(handle.cancel("explicit test cancellation"), 1)
            self.assertTrue(await asyncio.to_thread(entered.wait, 1))
            self.assertFalse(handle._done.is_set())
            self.assertTrue(
                any(
                    isinstance(e.payload, Diagnostic) and e.payload.code == "cancellation_requested"
                    for e in self.store.events.list(handle.owner.run_id)
                )
            )
            release.set()
            result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.CANCELLED
        )

    async def test_running_and_waiting_cancellation_resolves_input_and_reaps_children(self) -> None:
        for scenario in ("spawned-child", "ignore-first-cancel", "input-wait"):
            with self.subTest(scenario=scenario):
                backend = self.backend(scenario)
                handle = await backend.start(self.request())
                if scenario in {"input-wait", "unknown-input"}:
                    await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
                else:
                    await self.wait_code(handle, "fixture_child_started")
                await handle.cancel("cancel owned fixture")
                result = await self.result(handle)
                self.assertEqual(
                    self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.CANCELLED
                )
                self.assertEqual(result.completion, CompletionState.AMBIGUOUS)
                self.assertEqual(self.store.inputs.pending(handle.owner.run_id), ())
                self.assertTrue(handle.cleanup_confirmed)
                for pid in self.adapters[-1].child_pids:
                    with self.assertRaises(ProcessLookupError):
                        os.kill(pid, 0)

    async def test_confirmed_input_wait_pauses_active_clock_and_response_is_not_persisted(
        self,
    ) -> None:
        request = self.request(seconds=2)
        handle = await self.backend("input-wait").start(request)
        event = await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
        assert isinstance(event.payload, InputRequested)
        input_id, owner_id = event.payload.request_id, uuid4()
        await handle.claim_input(input_id, owner_id)
        await asyncio.sleep(2.2)  # Deliberately exceed the active budget during a confirmed wait.
        response = UserInput(input_id, handle.owner, owner_id, "private-response-never-record-this")
        await handle.submit_input(response)
        result = await self.result(handle)
        self.assertIsNone(result.failure)
        self.assertEqual(self.store.inputs.get(input_id).status, InputStatus.RESPONDED)
        timing = [
            e.payload
            for e in self.store.events.list(handle.owner.run_id)
            if isinstance(e.payload, ExecutionTimingObserved)
        ]
        self.assertTrue(any(snapshot.waiting_request_id == input_id for snapshot in timing))
        self.assertLess(timing[-1].active_seconds, 2)
        self.assertTrue(timing[-1].stopped)
        for row in self.db.connection.execute(
            "SELECT payload FROM events UNION ALL SELECT payload FROM input_requests"
        ):
            self.assertNotIn(response.content, row[0])
        for path in (self.db.state_dir / "transcripts").rglob("*"):
            if path.is_file():
                self.assertNotIn(response.content.encode(), path.read_bytes())

    async def test_unknown_prompt_does_not_pause_deadline_and_cannot_receive_input(self) -> None:
        handle = await self.backend("unknown-input").start(self.request(seconds=1))
        await self.wait_code(handle, "inspection_unavailable")
        self.assertEqual(self.store.inputs.pending(handle.owner.run_id), ())
        with self.assertRaises((KeyError, ValueError, BackendError)):
            await handle.claim_input(uuid4(), uuid4())
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.INTERRUPTED
        )
        self.assertEqual(self.store.inputs.pending(handle.owner.run_id), ())

    async def test_stale_duplicate_and_competing_input_responses_are_rejected(self) -> None:
        handle = await self.backend("input-wait").start(self.request())
        event = await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
        assert isinstance(event.payload, InputRequested)
        input_id, owner = event.payload.request_id, uuid4()
        await handle.claim_input(input_id, owner)
        with self.assertRaises(ValueError):
            await handle.claim_input(input_id, uuid4())
        with self.assertRaises(ValueError):
            await handle.submit_input(UserInput(input_id, handle.owner, uuid4(), "wrong owner"))
        response = UserInput(input_id, handle.owner, owner, "accepted")
        await handle.submit_input(response)
        with self.assertRaises((ValueError, BackendError)):
            await handle.submit_input(response)
        self.assertIsNone((await self.result(handle)).failure)

    async def test_unacknowledged_input_times_out_without_resending_or_resolving_as_responded(
        self,
    ) -> None:
        class NoAck(BackendFakeAdapter):
            def prepare(self, request: ExecutionRequest) -> Invocation:
                invocation = super().prepare(request)
                code = (
                    "import json, time; "
                    "print(json.dumps({'event':'ready'}), flush=True); "
                    "print(json.dumps({'event':'submitted'}), flush=True); "
                    "print(json.dumps({'event':'input_request','id':'1'}), flush=True); "
                    "input(); time.sleep(30)"
                )
                return replace(invocation, arguments=("-u", "-c", code))

        backend = self.backend(factory=lambda r: NoAck("input-wait"))
        handle = await backend.start(self.request())
        event = await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
        assert isinstance(event.payload, InputRequested)
        owner = uuid4()
        await handle.claim_input(event.payload.request_id, owner)
        with self.assertRaises(BackendError):
            await handle.submit_input(
                UserInput(event.payload.request_id, handle.owner, owner, "unacknowledged")
            )
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertEqual(
            self.store.inputs.get(event.payload.request_id).status, InputStatus.CANCELLED
        )
        attempts = [
            e
            for e in self.store.events.list(handle.owner.run_id)
            if isinstance(e.payload, Diagnostic) and e.payload.code == "input_delivery_started"
        ]
        self.assertEqual(len(attempts), 1)

    async def test_uncertain_partial_input_write_interrupts_without_repeating_delivery(
        self,
    ) -> None:
        handle = await self.backend("input-wait").start(self.request())
        event = await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
        assert isinstance(event.payload, InputRequested)
        owner = uuid4()
        await handle.claim_input(event.payload.request_id, owner)
        original = PtyTransport.send
        writes: list[int] = []

        def partial(transport: PtyTransport, data: bytes, *, submission: bool = False) -> None:
            writes.append(len(data))
            original(transport, data[:2], submission=submission)
            raise OSError("fixture partial write")

        with patch.object(PtyTransport, "send", partial):
            with self.assertRaises(BackendError):
                await handle.submit_input(
                    UserInput(event.payload.request_id, handle.owner, owner, "private")
                )
            await self.result(handle)
        self.assertEqual(len(writes), 1)
        self.assertEqual(
            self.store.inputs.get(event.payload.request_id).status, InputStatus.CANCELLED
        )

    async def test_early_artifacts_zero_exit_and_missing_completion_cannot_succeed(self) -> None:
        for scenario in (
            "ambiguous-completion",
            "abrupt-exit",
            "exit-without-artifact",
            "early-artifact",
        ):
            with self.subTest(scenario=scenario):
                handle = await self.backend(scenario).start(self.request(seconds=0.4))
                result = await self.result(handle)
                self.assertIsNotNone(result.failure)
                self.assertNotEqual(
                    self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.SUCCEEDED
                )
                self.assertEqual(result.artifacts, ())
        self.assertEqual(len(self.adapters), 4)

    async def test_capacity_and_stale_attempts_are_rejected_without_new_launch(self) -> None:
        backend = self.backend("hang")
        first = self.request()
        handle = await backend.start(first)
        await self.wait_code(handle, "fixture_hanging")
        second = self.request()
        with self.assertRaises(BackendBusy):
            await backend.start(second)
        self.assertEqual(
            self.store.attempts.get(second.attempt.owner.attempt_id).state, AttemptState.PENDING
        )
        await handle.cancel("finish capacity test")
        await self.result(handle)
        with self.assertRaises(BackendError):
            await backend.start(first)
        self.assertEqual(len(self.adapters), 1)

    async def test_cleanup_uncertainty_persistently_blocks_replacement_execution(self) -> None:
        profile = replace(
            self.profile,
            id=uuid4(),
            capabilities=replace(self.profile.capabilities, forced_cleanup=Support.UNKNOWN),
        )
        backend = self.backend()
        handle = await backend.start(self.request(profile=profile))
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertFalse(handle.cleanup_confirmed)
        replacement = self.request()
        with self.assertRaises(BackendBusy):
            await backend.start(replacement)
        with self.assertRaises(BackendBusy):
            await self.backend().start(replacement)

    async def test_adapter_provenance_failure_and_event_budget_stop_execution_with_cleanup(
        self,
    ) -> None:
        class Invalid(BackendFakeAdapter):
            def feed(
                self, data: bytes, *, observed_at: datetime, eof: bool = False
            ) -> tuple[Observation, ...]:
                return (
                    Observation(
                        EventScope(uuid4()),
                        Diagnostic("bad", "wrong scope"),
                        observed_at,
                        EventSource.CLIENT,
                    ),
                )

        class Overflow(BackendFakeAdapter):
            def feed(
                self, data: bytes, *, observed_at: datetime, eof: bool = False
            ) -> tuple[Observation, ...]:
                return super().feed(data, observed_at=observed_at, eof=eof) + (
                    self._observation(Diagnostic("first", "Fixture event"), observed_at),
                    self._observation(Diagnostic("second", "Fixture event"), observed_at),
                )

        for factory, options in (
            (lambda r: Invalid("complete"), self.options),
            (lambda r: BackendFakeAdapter("complete"), replace(self.options, max_client_events=2)),
            (
                lambda r: Overflow("complete"),
                replace(self.options, max_pending_observations=1),
            ),
        ):
            with self.subTest(options=options):
                handle = await self.backend(factory=factory, options=options).start(self.request())
                result = await self.result(handle)
                self.assertIsNotNone(result.failure)
                self.assertTrue(handle.cleanup_confirmed)
                self.assertLess(len(self.store.events.list(handle.owner.run_id)), 50)

    async def test_final_persistence_error_reaps_transport_and_blocks_a_new_backend(self) -> None:
        original = EventRepository.append

        def fail_cleanup(repository: EventRepository, observation: Observation) -> Event:
            if isinstance(observation.payload, CleanupObserved):
                raise OSError("fixture persistence error")
            return original(repository, observation)

        backend = self.backend()
        with patch.object(EventRepository, "append", fail_cleanup):
            handle = await backend.start(self.request())
            with self.assertRaises(BackendError):
                await self.result(handle)
        self.assertFalse(handle.cleanup_confirmed)
        with self.assertRaises(BackendBusy):
            await self.backend().start(self.request())

    async def test_cancelling_a_result_waiter_does_not_cancel_execution(self) -> None:
        handle = await self.backend("input-wait").start(self.request())
        waiter = asyncio.create_task(handle.collect_result())
        await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
        waiter.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await waiter
        self.assertFalse(handle._done.is_set())
        await handle.cancel("explicit cancellation after detach")
        await self.result(handle)

    async def test_verified_manual_startup_allows_delayed_submission(self) -> None:
        backend = self.backend(
            factory=lambda r: ReadyManualAdapter(submit_delay=1.0),
            options=replace(self.options, startup_seconds=0.5),
        )
        handle = await backend.start(self.request(seconds=2.5))
        await self.wait_code(handle, "fixture_hanging")
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).submission, SubmissionState.SUBMITTED
        )
        await handle.cancel("test complete")
        result = await self.result(handle)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "cancelled")
        self.assertTrue(handle.cleanup_confirmed)

    async def test_ready_manual_client_still_obeys_active_budget_without_submission(self) -> None:
        backend = self.backend(
            factory=lambda r: ReadyManualAdapter(),
            options=replace(self.options, startup_seconds=0.5),
        )
        handle = await backend.start(self.request(seconds=1.2))
        result = await self.result(handle)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "active_deadline")
        self.assertTrue(result.failure.effects_uncertain)
        self.assertEqual(result.submission, SubmissionState.UNKNOWN)
        self.assertIsNotNone(self.store.sessions.get(handle.session_id).client_session_id)
        self.assertTrue(handle.cleanup_confirmed)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )

    async def test_manual_startup_still_requires_opted_in_readiness_evidence(self) -> None:
        for silent, confirms_startup in ((True, True), (False, False)):

            def factory(
                request: ExecutionRequest, silent: bool = silent, confirms: bool = confirms_startup
            ) -> ClientAdapter:
                return ReadyManualAdapter(silent=silent, confirms_startup=confirms)

            backend = self.backend(
                factory=factory, options=replace(self.options, startup_seconds=0.5)
            )
            handle = await backend.start(self.request(seconds=2.5))
            result = await self.result(handle)
            assert result.failure is not None
            self.assertEqual(result.failure.code, "startup_deadline")
            self.assertEqual(result.submission, SubmissionState.UNKNOWN)
            self.assertTrue(handle.cleanup_confirmed)

    async def test_startup_deadline_and_preflight_failure_do_not_trigger_retry(self) -> None:
        class StartupHang(BackendFakeAdapter):
            def prepare(self, request: ExecutionRequest) -> Invocation:
                return replace(
                    super().prepare(request), arguments=("-u", "-c", "import time; time.sleep(30)")
                )

        backend = self.backend(
            factory=lambda r: StartupHang("hang"),
            options=replace(self.options, startup_seconds=0.2),
        )
        handle = await backend.start(self.request())
        result = await self.result(handle)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "startup_deadline")
        self.assertEqual(result.submission, SubmissionState.UNKNOWN)
        profile = replace(
            self.profile,
            id=uuid4(),
            name="codex",
            tested_versions=(TESTED_VERSION,),
            capabilities=OBSERVED_CAPABILITIES,
        )
        preflight = self.backend(factory=lambda r: CodexAdapter())
        with patch("ai_orchestrator.orchestration.backend.PtyTransport") as launch:
            handle = await preflight.start(self.request(profile=profile))
            result = await self.result(handle)
        launch.assert_not_called()
        assert result.failure is not None
        self.assertEqual(result.failure.code, "preflight_rejected")
        self.assertFalse(result.failure.effects_uncertain)
        self.assertEqual(result.submission, SubmissionState.NOT_SUBMITTED)
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.FAILED
        )

    async def test_late_completion_during_cancel_cannot_revive_terminal_attempt(self) -> None:
        class Late(BackendFakeAdapter):
            def feed(
                self, data: bytes, *, observed_at: datetime, eof: bool = False
            ) -> tuple[Observation, ...]:
                observations = super().feed(data, observed_at=observed_at, eof=eof)
                if any(
                    isinstance(o.payload, Diagnostic) and o.payload.code == "fixture_cancelled"
                    for o in observations
                ):
                    observations += (
                        self._observation(
                            CompletionObserved(CompletionState.CONFIRMED), observed_at
                        ),
                    )
                return observations

        handle = await self.backend(factory=lambda r: Late("hang")).start(self.request())
        await self.wait_code(handle, "fixture_hanging")
        await handle.cancel("cancel before completion")
        result = await self.result(handle)
        self.assertEqual(result.completion, CompletionState.AMBIGUOUS)
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.CANCELLED
        )
        self.assertTrue(
            any(
                isinstance(e.payload, CompletionObserved)
                and e.payload.state is CompletionState.CONFIRMED
                and e.source is EventSource.CLIENT
                for e in self.store.events.list(handle.owner.run_id)
            )
        )

    async def test_client_failure_and_abnormal_exit_remain_separate_from_turn_completion(
        self,
    ) -> None:
        class FailureAdapter(BackendFakeAdapter):
            def feed(
                self, data: bytes, *, observed_at: datetime, eof: bool = False
            ) -> tuple[Observation, ...]:
                observations = super().feed(data, observed_at=observed_at, eof=eof)
                if any(
                    isinstance(o.payload, CompletionObserved)
                    and o.payload.state is CompletionState.CONFIRMED
                    for o in observations
                ):
                    observations += (
                        self._observation(
                            ClientFailureObserved(
                                Failure("command_failed", "Tool command failed.")
                            ),
                            observed_at,
                        ),
                    )
                return observations

        handle = await self.backend(factory=lambda r: FailureAdapter("complete")).start(
            self.request()
        )
        result = await self.result(handle)
        self.assertEqual(result.completion, CompletionState.CONFIRMED)
        self.assertEqual(result.exit_code, 0)
        self.assertIsNotNone(result.failure)

        class BadExit(BackendFakeAdapter):
            def prepare(self, request: ExecutionRequest) -> Invocation:
                code = (
                    "import json; "
                    + "; ".join(
                        f"print(json.dumps({{'event': {event!r}}}), flush=True)"
                        for event in ("ready", "submitted", "completed")
                    )
                    + "; raise SystemExit(23)"
                )
                return replace(super().prepare(request), arguments=("-u", "-c", code))

        handle = await self.backend(factory=lambda r: BadExit("complete")).start(self.request())
        result = await self.result(handle)
        self.assertEqual(result.completion, CompletionState.CONFIRMED)
        self.assertEqual(result.exit_code, 23)
        self.assertIsNotNone(result.failure)

    async def test_thread_creation_failure_is_durable_and_known_pre_submission(self) -> None:
        backend = self.backend()
        request = self.request()
        with patch.object(
            threading.Thread, "start", side_effect=RuntimeError("fixture thread failure")
        ):
            with self.assertRaises(BackendError):
                await backend.start(request)
        attempt = self.store.attempts.get(request.attempt.owner.attempt_id)
        self.assertEqual(attempt.state, AttemptState.FAILED)
        self.assertEqual(attempt.submission, SubmissionState.NOT_SUBMITTED)
        assert attempt.result is not None and attempt.result.failure is not None
        self.assertFalse(attempt.result.failure.effects_uncertain)
        self.assertEqual(len(self.adapters), 0)
        handle = await backend.start(self.request())
        self.assertIsNone((await self.result(handle)).failure)

    async def test_default_codex_factory_uses_prepared_spec_and_real_pty_without_real_ai(
        self,
    ) -> None:
        binary = self.root / "fake-codex"
        fixture = Path(__file__).parent / "fixtures" / "codex_exec_success.jsonl"
        binary.write_text(
            f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
            f"if '--version' in sys.argv: print({TESTED_VERSION!r})\n"
            f"else: sys.stdout.buffer.write(Path({str(fixture)!r}).read_bytes())\n"
        )
        binary.chmod(0o700)
        profile = replace(
            self.profile,
            id=uuid4(),
            name="codex",
            executable=binary,
            tested_versions=(TESTED_VERSION,),
            capabilities=OBSERVED_CAPABILITIES,
        )
        request = self.request(profile=profile)
        metadata = self.db.paths.directory("workspaces/metadata")
        specification = TaskSpec(
            self.root,
            "HEAD",
            request.task.brief,
            ("result.txt",),
            "codex",
            requirements=CodexRequirements(needs_write=True, forced_cleanup=False),
        )
        write_private_json(metadata / "spec.json", specification.to_mapping())
        backend = PtyExecutionBackend(self.store, options=self.options)
        self.addAsyncCleanup(backend.aclose)
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
        ):
            handle = await backend.start(request)
            result = await self.result(handle)
        self.assertEqual(result.completion, CompletionState.CONFIRMED)
        self.assertEqual(result.usage.input_tokens, 100)
        self.assertEqual(
            self.store.sessions.get(handle.session_id).client_session_id, "sanitized-client-session"
        )
        assert result.failure is not None
        self.assertEqual(result.failure.code, "cleanup_uncertain")
        self.assertFalse(handle.cleanup_confirmed)

    async def test_input_queue_and_message_sizes_are_bounded_before_delivery(self) -> None:
        entered, release = threading.Event(), threading.Event()

        class Held(BackendFakeAdapter):
            def prepare(self, request: ExecutionRequest) -> Invocation:
                entered.set()
                release.wait(3)
                return super().prepare(request)

        backend = self.backend(factory=lambda r: Held("complete"))
        self.addCleanup(release.set)
        handle = await backend.start(self.request())
        self.assertTrue(await asyncio.to_thread(entered.wait, 1))
        response = UserInput(uuid4(), handle.owner, uuid4(), "invalid pending request")
        with self.assertRaises(ValueError):
            await handle.submit_input(replace(response, content="x" * 4097))
        with self.assertRaises(ValueError):
            await handle.cancel("\ud800")
        queued = [
            asyncio.create_task(handle.submit_input(response))
            for _ in range(self.options.command_capacity)
        ]
        await asyncio.sleep(0)
        with self.assertRaises(BackendBusy):
            await handle.submit_input(response)
        release.set()
        outcomes = await asyncio.gather(*queued, return_exceptions=True)
        self.assertTrue(all(isinstance(outcome, ValueError) for outcome in outcomes))
        self.assertIsNone((await self.result(handle)).failure)

    async def test_incomplete_cleanup_drain_never_certifies_terminal_output(self) -> None:
        original = PtyTransport.close

        def truncated(transport: PtyTransport) -> None:
            original(transport)
            transport.output_eof = False

        with patch.object(PtyTransport, "close", truncated):
            handle = await self.backend().start(self.request())
            result = await self.result(handle)
        self.assertEqual(result.completion, CompletionState.AMBIGUOUS)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "output_drain_incomplete")
        self.assertTrue(handle.cleanup_confirmed)

    async def test_adapter_cannot_launch_outside_the_requested_workspace(self) -> None:
        outside = self.root

        class WrongWorkspace(BackendFakeAdapter):
            def prepare(self, request: ExecutionRequest) -> Invocation:
                return replace(super().prepare(request), cwd=outside)

        with patch("ai_orchestrator.orchestration.backend.PtyTransport") as launch:
            handle = await self.backend(factory=lambda r: WrongWorkspace("complete")).start(
                self.request()
            )
            result = await self.result(handle)
        launch.assert_not_called()
        assert result.failure is not None
        self.assertFalse(result.failure.effects_uncertain)
        self.assertEqual(result.failure.code, "preflight_rejected")

    async def test_existing_invocation_evidence_blocks_launch_without_overwriting_it(self) -> None:
        request = self.request()
        evidence = self.db.paths.directory("invocations") / f"{request.session.id}.json"
        evidence.write_text("retained invocation")
        evidence.chmod(0o600)
        handle = await self.backend().start(request)
        result = await self.result(handle)
        self.assertEqual(result.submission, SubmissionState.NOT_SUBMITTED)
        self.assertIsNotNone(result.failure)
        self.assertEqual(evidence.read_text(), "retained invocation")
        self.assertFalse((self.db.state_dir / "transcripts" / str(request.session.id)).exists())

    async def test_runtime_proof_is_separate_from_client_capabilities_and_preserves_guest_exit(
        self,
    ) -> None:
        class Boundary(ContainerScope):
            def __init__(self, exit_code: int, confirmed: bool) -> None:
                self.exit_code = exit_code
                self.confirmed = confirmed
                self.closed = False

            def verify_version(self, expected: str, workspace: Path) -> None:
                self.asserted_version = expected

            def prepare(self, invocation: Invocation) -> Invocation:
                return invocation  # Trusted controlled-client dependency, no Docker claim.

            def close(self) -> bool:
                self.closed = True
                return self.confirmed

        profile = replace(
            self.profile,
            id=uuid4(),
            capabilities=replace(self.profile.capabilities, forced_cleanup=Support.UNKNOWN),
            container=ContainerSettings(
                "sha256:" + "a" * 64, Path("/engine.sock"), str(self.profile.executable)
            ),
        )
        request = self.request(profile=profile)
        scope = Boundary(7, True)
        backend = PtyExecutionBackend(
            self.store,
            options=self.options,
            adapter_factory=lambda request: BackendFakeAdapter("complete"),
            boundary_factory=lambda request, store: scope,
        )
        self.addAsyncCleanup(backend.aclose)
        handle = await backend.start(request)
        result = await self.result(handle)
        self.assertTrue(scope.closed)
        self.assertTrue(handle.cleanup_confirmed)
        self.assertEqual(
            result.exit_code, 7
        )  # Host attach exited 0; guest status is authoritative.
        self.assertIsNotNone(result.failure)
        self.assertNotEqual(self.store.tasks.get(request.task.id).state, TaskState.SUCCEEDED)

    async def test_uncertain_runtime_cleanup_blocks_replacement_even_with_no_local_process(
        self,
    ) -> None:
        class Boundary(ContainerScope):
            exit_code = None

            def __init__(self) -> None:
                pass

            def verify_version(self, expected: str, workspace: Path) -> None:
                raise BackendError("controlled pre-launch boundary failure")

            def close(self) -> bool:
                return False

        profile = replace(
            self.profile,
            id=uuid4(),
            container=ContainerSettings(
                "sha256:" + "a" * 64, Path("/engine.sock"), str(self.profile.executable)
            ),
        )
        request = self.request(profile=profile)
        backend = PtyExecutionBackend(
            self.store,
            options=self.options,
            adapter_factory=lambda request: BackendFakeAdapter("complete"),
            boundary_factory=lambda request, store: Boundary(),
        )
        self.addAsyncCleanup(backend.aclose)
        handle = await backend.start(request)
        result = await self.result(handle)
        self.assertEqual(result.submission, SubmissionState.NOT_SUBMITTED)
        self.assertFalse(handle.cleanup_confirmed)
        with self.assertRaises(BackendBusy):
            PtyExecutionBackend(self.store).require_capacity()

    async def test_linux_candidate_paths_terminal_and_final_message_are_evidence_bound(
        self,
    ) -> None:
        image = "sha256:" + "a" * 64
        profile = replace(
            self.profile,
            id=uuid4(),
            tested_versions=(TESTED_VERSION,),
            capabilities=OBSERVED_CAPABILITIES,
            container=ContainerSettings(image, Path("/engine.sock"), nested_sandbox=True),
        )
        request = self.request(profile=profile)
        with patch.dict(
            "ai_orchestrator.adapters.codex_linux.VERIFIED_LINUX_IMAGES", {image: TESTED_VERSION}
        ):
            invocation = LinuxCodexAdapter(CodexRequirements(needs_write=True)).prepare(request)
            self.assertEqual(str(invocation.executable), "/usr/local/bin/codex")
            self.assertIn("--skip-git-repo-check", invocation.arguments)
            self.assertIn("/workspace/.ai-orchestrator-final.txt", invocation.arguments)
            assert profile.container is not None
            changed = replace(
                profile,
                container=replace(profile.container, client_executable="/workspace/impostor"),
            )
            with self.assertRaises(ConfigurationError):
                LinuxCodexAdapter().prepare(replace(request, profile=changed))
            resized = replace(
                request,
                session=replace(request.session, size=replace(request.session.size, rows=25)),
            )
            with self.assertRaises(ConfigurationError):
                LinuxCodexAdapter().prepare(resized)
            (request.workspace.path / ".ai-orchestrator-final.txt").write_text("stale")
            with self.assertRaises(ConfigurationError):
                LinuxCodexAdapter().prepare(request)

    async def test_registered_claude_parser_through_owned_backend(self) -> None:
        """Controlled boundary/PTY replay tests parsing, not real Docker compatibility."""
        from ai_orchestrator.adapters.claude_profile import (
            OBSERVED_CAPABILITIES as CLAUDE_CAPABILITIES,
        )
        from ai_orchestrator.adapters.claude_profile import TESTED_VERSION as CLAUDE_VERSION
        from ai_orchestrator.domain.models import CredentialLayout

        fixture = Path(__file__).parent / "fixtures" / "claude_print_success.jsonl"
        success = fixture.read_bytes()
        cases = {
            "success": (success, False),
            "oversized": (b"x" * (1024 * 1024 + 1), True),
            "contradiction": (success + b'{"type":"unknown"}\n', True),
            "denial": (
                success.replace(b'"permission_denials": []', b'"permission_denials": [{}]'),
                False,
            ),
            "cancel": (success, True),
        }

        class Boundary(ContainerScope):
            exit_code = 0

            def __init__(self, program: Path) -> None:
                self.program = program
                self.version = ""

            def verify_version(self, expected: str, workspace: Path) -> None:
                self.version = expected

            def prepare(self, invocation: Invocation) -> Invocation:
                return replace(
                    invocation,
                    executable=Path(sys.executable).resolve(),
                    arguments=(str(self.program),),
                )

            def close(self) -> bool:
                return True

        for name, (data, stay_alive) in cases.items():
            with self.subTest(name=name):
                code = (
                    "import sys,time; from pathlib import Path; "
                    "Path('result.txt').write_text('early artifact'); "
                    f"sys.stdout.buffer.write({data!r}); sys.stdout.buffer.flush(); "
                    f"time.sleep({30 if stay_alive else 0})"
                )
                program = self.root / f"replay-{name}.py"
                program.write_text(code)
                profile = replace(
                    self.profile,
                    id=uuid4(),
                    name="custom-label",
                    adapter_kind="claude",
                    tested_versions=(CLAUDE_VERSION,),
                    capabilities=CLAUDE_CAPABILITIES,
                    container=ContainerSettings(
                        "sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53",
                        self.root / "engine.sock",
                        "/usr/local/bin/claude",
                        "fixture-login",
                        credential_layout=CredentialLayout.CLAUDE,
                    ),
                )
                request = self.request(profile=profile, cap=4 * 1024 * 1024)
                specification = TaskSpec(
                    self.root, "HEAD", request.task.brief, ("result.txt",), profile.name
                )
                metadata = self.db.paths.directory("workspaces/metadata")
                write_private_json(metadata / "spec.json", specification.to_mapping())
                scope = Boundary(program)

                def boundary_factory(
                    request: ExecutionRequest, store: Store, boundary: Boundary = scope
                ) -> ContainerScope:
                    return boundary

                backend = PtyExecutionBackend(
                    self.store, options=self.options, boundary_factory=boundary_factory
                )
                self.addAsyncCleanup(backend.aclose)
                with (
                    patch("platform.system", return_value="Darwin"),
                    patch("platform.machine", return_value="arm64"),
                    patch("platform.mac_ver", return_value=("26.3", (), "")),
                ):
                    handle = await backend.start(request)
                    if name == "cancel":
                        await self.wait_code(handle, "claude_result_observed")
                        self.assertFalse(handle._result.done())
                        await asyncio.wait_for(handle.cancel("fixture cancellation"), 2)
                    result = await self.result(handle)
                self.assertEqual(scope.version, CLAUDE_VERSION)
                self.assertTrue(handle.cleanup_confirmed)
                self.assertEqual(result.artifacts, ())
                self.assertNotEqual(
                    self.store.tasks.get(request.task.id).state, TaskState.SUCCEEDED
                )
                if name == "success":
                    self.assertIsNone(result.failure)
                    self.assertEqual(result.completion, CompletionState.CONFIRMED)
                    self.assertEqual(result.submission, SubmissionState.SUBMITTED)
                else:
                    self.assertIsNotNone(result.failure)
                await backend.aclose()

    async def manual(
        self,
        *,
        prompt: str = "ambiguous",
        after: str = "hang",
        exit_after: float = 0,
        confirmation: bool = False,
    ) -> tuple[PtyExecutionHandle, Inspections, InspectionRequest]:
        handle = await self.backend(
            factory=lambda r: ManualFixtureAdapter(
                prompt=prompt, after=after, exit_after=exit_after, confirmation=confirmation
            )
        ).start(self.request())
        await self.wait_code(handle, "inspection_opened")
        inspections = Inspections(self.store)
        request = inspections.current(handle.session_id)
        assert request is not None
        return handle, inspections, request

    async def test_inspection_scope_claims_delivery_uncertainty_and_secret(self) -> None:
        handle, inspections, request = await self.manual(prompt="unknown")
        self.assertEqual(self.store.inputs.pending(handle.owner.run_id), ())
        self.assertEqual(
            self.store.tasks.get(handle.owner.task_id).state, TaskState.WAITING_FOR_INSPECTION
        )
        owner = uuid4()
        with self.assertRaises(BackendError):
            await handle.inspect(request.id, owner, cursor=request.evidence_cursor, action="wait")
        await handle.claim_inspection(request.id, owner)
        with self.assertRaises(ValueError):
            await handle.claim_inspection(request.id, uuid4())
        with self.assertRaises(BackendError):
            await handle.inspect(request.id, owner, cursor=-1, action="continue")
        with self.assertRaises(ValueError):
            await handle.submit_manual_input(
                UserInput(request.id, replace(handle.owner, task_id=uuid4()), owner, "cross-task"),
                cursor=request.evidence_cursor,
            )
        with self.assertRaises(BackendError):
            await handle.inspect(
                request.id, owner, cursor=request.evidence_cursor, action="confirm_completion"
            )
        response = UserInput(request.id, handle.owner, owner, "private-manual-response")
        with self.assertRaises(BackendError):
            await handle.submit_manual_input(
                replace(response, input_owner_id=uuid4()), cursor=request.evidence_cursor
            )
        delivery = await handle.submit_manual_input(response, cursor=request.evidence_cursor)
        self.assertEqual(delivery, "uncertain")
        with self.assertRaises(BackendError):
            await handle.submit_manual_input(response, cursor=request.evidence_cursor)
        self.assertEqual(
            self.db.connection.execute(
                "SELECT state FROM input_deliveries WHERE request_id=?", (str(request.id),)
            ).fetchone()[0],
            "uncertain",
        )
        await handle.release_inspection(request.id, owner)
        next_owner = uuid4()
        await handle.claim_inspection(request.id, next_owner)
        with self.assertRaises(BackendError):
            await handle.submit_manual_input(
                replace(response, input_owner_id=next_owner), cursor=request.evidence_cursor
            )
        await handle.cancel("cancel while inspecting")
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).state, AttemptState.CANCELLED
        )
        self.assertEqual(inspections.get(request.id).status, "closed")
        self.assertTrue(handle.cleanup_confirmed)
        for row in self.db.connection.execute("SELECT payload FROM events"):
            self.assertNotIn(response.content, row[0])
        for path in (self.db.state_dir / "transcripts").rglob("*"):
            if path.is_file():
                self.assertNotIn(response.content.encode(), path.read_bytes())

    async def test_manual_wait_pauses_only_after_explicit_inspection(self) -> None:
        handle, inspections, request = await self.manual()
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        await asyncio.sleep(0.1)
        await handle.inspect(request.id, owner, cursor=request.evidence_cursor, action="wait")
        await asyncio.sleep(0.1)
        await handle.inspect(request.id, owner, cursor=request.evidence_cursor, action="continue")
        self.assertEqual(inspections.get(request.id).status, "resolved")
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).completion,
            CompletionState.NOT_OBSERVED,
        )
        with self.assertRaises(BackendError):
            await handle.inspect(request.id, owner, cursor=request.evidence_cursor, action="wait")
        await handle.cancel("end continued fixture")
        await self.result(handle)
        timing = [
            e.payload
            for e in self.store.events.list(handle.owner.run_id)
            if isinstance(e.payload, ExecutionTimingObserved)
        ]
        self.assertTrue(any(t.waiting_request_id == request.id for t in timing))

    async def test_process_exit_during_inspection_does_not_accept_or_revive(self) -> None:
        handle, inspections, request = await self.manual(exit_after=0.2)
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertEqual(inspections.get(request.id).status, "closed")
        with self.assertRaises(BackendError):
            await handle.claim_inspection(request.id, uuid4())
        self.assertEqual(result.artifacts, ())
        self.assertTrue(handle.cleanup_confirmed)

    async def test_new_protocol_completion_resolves_inspection_but_needs_validation(self) -> None:
        handle, inspections, request = await self.manual(after="complete")
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        await handle.submit_manual_input(
            UserInput(request.id, handle.owner, owner, "go"), cursor=request.evidence_cursor
        )
        result = await self.result(handle)
        self.assertIsNone(result.failure)
        self.assertEqual(result.completion, CompletionState.CONFIRMED)
        self.assertEqual(inspections.get(request.id).status, "resolved")
        with self.assertRaises(ValueError):
            result.validate_success(handle.request.task.criteria)

    async def test_manual_completion_intent_requires_clean_exit_and_cleanup(self) -> None:
        for cleanup_ok in (True, False):
            with self.subTest(cleanup_ok=cleanup_ok):
                handle, inspections, request = await self.manual(after="exit", confirmation=True)
                owner = uuid4()
                await handle.claim_inspection(request.id, owner)
                await handle.submit_manual_input(
                    UserInput(request.id, handle.owner, owner, "go"), cursor=request.evidence_cursor
                )
                await handle.inspect(
                    request.id,
                    owner,
                    cursor=inspections.cursor(handle.session_id),
                    action="confirm_completion",
                )
                self.assertFalse(handle._result.done())
                original = PtyTransport.close

                def close(
                    transport: PtyTransport,
                    original: Callable[[PtyTransport], None] = original,
                    cleanup_ok: bool = cleanup_ok,
                ) -> None:
                    original(transport)
                    if not cleanup_ok:
                        transport.master = 999999

                with patch.object(PtyTransport, "close", close):
                    result = await self.result(handle)
                if cleanup_ok:
                    self.assertIsNone(result.failure)
                    self.assertEqual(result.completion, CompletionState.CONFIRMED)
                else:
                    self.assertIsNotNone(result.failure)
                    self.assertFalse(handle.cleanup_confirmed)
                    self.assertNotEqual(result.completion, CompletionState.CONFIRMED)
                    with self.assertRaises(BackendBusy):
                        handle.backend.require_capacity()
                self.assertEqual(result.artifacts, ())

    async def test_disconnect_during_manual_write_never_transfers_or_replays(self) -> None:
        handle, inspections, request = await self.manual()
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        entered, release = threading.Event(), threading.Event()
        self.addCleanup(release.set)
        original = PtyTransport.send

        def held(transport: PtyTransport, data: bytes, *, submission: bool = False) -> None:
            entered.set()
            release.wait(3)
            return original(transport, data, submission=submission)

        with patch.object(PtyTransport, "send", held):
            delivery = asyncio.create_task(
                handle.submit_manual_input(
                    UserInput(request.id, handle.owner, owner, "go"), cursor=request.evidence_cursor
                )
            )
            self.assertTrue(await asyncio.to_thread(entered.wait, 2))
            delivery.cancel()
            await asyncio.gather(delivery, return_exceptions=True)
            await handle.release_inspection(request.id, owner)
            successor = uuid4()
            await handle.claim_inspection(request.id, successor)
            release.set()
            with self.assertRaises(BackendError):
                await handle.submit_manual_input(
                    UserInput(request.id, handle.owner, successor, "go"),
                    cursor=request.evidence_cursor,
                )
        self.assertEqual(
            self.db.connection.execute(
                "SELECT count(*) FROM input_deliveries WHERE request_id=?", (str(request.id),)
            ).fetchone()[0],
            1,
        )
        await handle.cancel("end disconnected fixture")
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)
        self.assertEqual(result.completion, CompletionState.AMBIGUOUS)

    async def test_fault_after_delivery_intent_never_retries_write(self) -> None:
        handle, inspections, request = await self.manual()
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        response = UserInput(request.id, handle.owner, owner, "go")
        with patch.object(
            PtyTransport, "send", side_effect=OSError("injected write failure")
        ) as send:
            with self.assertRaises(BackendError):
                await handle.submit_manual_input(response, cursor=request.evidence_cursor)
            with self.assertRaises(BackendError):
                await handle.submit_manual_input(response, cursor=request.evidence_cursor)
            self.assertEqual(send.call_count, 1)
        await handle.cancel("end fault fixture")
        await self.result(handle)

    async def test_genuine_prompt_keeps_client_source_and_missing_ack_enters_inspection(
        self,
    ) -> None:
        handle = await self.backend(factory=lambda r: ManualFixtureAdapter(prompt="genuine")).start(
            self.request()
        )
        event = await self.wait_event(handle, lambda e: isinstance(e.payload, InputRequested))
        self.assertEqual(event.source, EventSource.CLIENT)
        assert isinstance(event.payload, InputRequested)
        owner = uuid4()
        await handle.claim_input(event.payload.request_id, owner)
        with self.assertRaises(BackendError):
            await handle.submit_input(
                UserInput(event.payload.request_id, handle.owner, owner, "go")
            )
        await self.wait_code(handle, "inspection_opened")
        request = Inspections(self.store).current(handle.session_id)
        self.assertIsNotNone(request)
        self.assertEqual(
            self.store.inputs.get(event.payload.request_id).status, InputStatus.DECLINED
        )
        self.assertFalse(handle._result.done())
        await handle.cancel("end genuine prompt fixture")
        result = await self.result(handle)
        self.assertIsNotNone(result.failure)

    async def test_fault_before_delivery_commit_sends_nothing(self) -> None:
        from ai_orchestrator.orchestration.backend import _Worker

        handle, inspections, request = await self.manual()
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        original = _Worker._observe

        def observe(worker: _Worker, payload: Payload) -> None:
            if isinstance(payload, Diagnostic) and payload.code == "manual_delivery_started":
                raise OSError("injected journal fault")
            return original(worker, payload)

        with patch.object(_Worker, "_observe", observe), patch.object(PtyTransport, "send") as send:
            with self.assertRaises(BackendError):
                await handle.submit_manual_input(
                    UserInput(request.id, handle.owner, owner, "go"), cursor=request.evidence_cursor
                )
            send.assert_not_called()
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM input_deliveries").fetchone()[0], 0
        )
        await handle.cancel("end journal fault fixture")
        await self.result(handle)

    async def test_inspection_migration_preserves_v8_history_and_rolls_back_faults(self) -> None:
        import sqlite3

        request = self.request()
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
            "DELETE FROM schema_migrations WHERE version>=9; PRAGMA user_version=8;"
        )
        with Database(self.db.state_dir, read_only=True) as old:
            self.assertEqual(
                Store(old).attempts.get(request.attempt.owner.attempt_id), request.attempt
            )
            self.assertIsNone(
                old.connection.execute(
                    "SELECT 1 FROM sqlite_master WHERE name='inspection_requests'"
                ).fetchone()
            )
        migration = Path("src/ai_orchestrator/storage/migrations/009_inspection.sql").read_text()
        with patch("ai_orchestrator.storage.database.files") as resource:
            resource.return_value.joinpath.return_value.read_text.return_value = (
                migration + "BAD SQL;"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.db.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 8)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='inspection_requests'"
            ).fetchone()
        )
        with Database(self.db.state_dir) as upgraded:
            self.assertEqual(
                Store(upgraded).attempts.get(request.attempt.owner.attempt_id), request.attempt
            )
            self.assertEqual(upgraded.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(
                upgraded.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )

    async def test_manual_confirmation_cannot_override_client_permission_failure(self) -> None:
        class Denied(ManualFixtureAdapter):
            def feed(
                self, data: bytes, *, observed_at: datetime, eof: bool = False
            ) -> tuple[Observation, ...]:
                observations = super().feed(data, observed_at=observed_at, eof=eof)
                if any(
                    isinstance(o.payload, Diagnostic) and o.payload.code == "fixture_answer"
                    for o in observations
                ):
                    observations += (
                        self._observation(
                            ClientFailureObserved(
                                Failure("permission_denied", "Fixture permission denial.")
                            ),
                            observed_at,
                        ),
                    )
                return observations

        handle = await self.backend(
            factory=lambda r: Denied(after="exit", confirmation=True)
        ).start(self.request())
        await self.wait_code(handle, "inspection_opened")
        inspections = Inspections(self.store)
        request = inspections.current(handle.session_id)
        assert request is not None
        owner = uuid4()
        await handle.claim_inspection(request.id, owner)
        await handle.submit_manual_input(
            UserInput(request.id, handle.owner, owner, "go"), cursor=request.evidence_cursor
        )
        await self.wait_code(handle, "fixture_answer")
        await handle.inspect(
            request.id,
            owner,
            cursor=inspections.cursor(handle.session_id),
            action="confirm_completion",
        )
        result = await self.result(handle)
        assert result.failure is not None
        self.assertEqual(result.failure.code, "permission_denied")
        self.assertNotEqual(result.completion, CompletionState.CONFIRMED)
        self.assertEqual(result.artifacts, ())
