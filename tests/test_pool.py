"""Fake clients through the production supervisor, coordinator and PTY pool."""

import asyncio
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch
from uuid import UUID, uuid4

import test_submission
from fixtures.fake_adapter import VERSION
from fixtures.supervisor_service import ServiceAdapter

from ai_orchestrator.adapters.base import ClientAdapter
from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import (
    CleanupObserved,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    Observation,
)
from ai_orchestrator.domain.models import Capabilities, Support
from ai_orchestrator.execution import ExecutionRequest, UserInput
from ai_orchestrator.orchestration.backend import (
    BackendOptions,
    PtyExecutionBackend,
    PtyExecutionHandle,
)
from ai_orchestrator.orchestration.coordinator import Coordinator, OwnershipError
from ai_orchestrator.orchestration.submission import TaskSpec
from ai_orchestrator.orchestration.supervisor import Supervisor
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store


class PoolTests(IsolatedAsyncioTestCase):
    async def test_stopping_service_accepts_status_and_subscription_connections(self) -> None:
        import tempfile

        from ai_orchestrator.orchestration.ipc import receive, send

        await self.start(self.mapping(capacity=1))
        await self.waiting(1)
        pool = self.service.pool
        assert pool is not None
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            path = str(Path(temporary) / "observe.sock")
            try:
                server = await asyncio.start_unix_server(self.service.connection, path=path)
            except PermissionError:
                self.skipTest("outer sandbox denies Unix socket binding")
            self.service.stopping.set()
            reader, writer = await asyncio.open_unix_connection(path)
            try:
                for _ in range(2):
                    identity = str(uuid4())
                    await send(
                        writer, {"version": 3, "id": identity, "method": "status", "params": {}}
                    )
                    response = await asyncio.wait_for(receive(reader), 1)
                    self.assertEqual(response["id"], identity)
                    self.assertNotIn("error", response)
                await send(
                    writer,
                    {
                        "version": 3,
                        "id": str(uuid4()),
                        "method": "subscribe",
                        "params": {"run_id": str(pool.coordinator.run_id), "after": 0},
                    },
                )
                acknowledgement = await asyncio.wait_for(receive(reader), 1)
                result = acknowledgement["result"]
                assert isinstance(result, dict)
                self.assertIn("subscribed", result)
                event = await asyncio.wait_for(receive(reader), 1)
                result = event["result"]
                assert isinstance(result, dict)
                self.assertIn("event", result)
            finally:
                writer.close()
                await writer.wait_closed()
                server.close()
                await server.wait_closed()
                connections = tuple(self.service.connections)
                for connection in connections:
                    connection.cancel()
                await asyncio.gather(*connections, return_exceptions=True)

    async def test_uncertain_validation_cleanup_retains_session_reservation(self) -> None:
        from test_validation import StubChecks

        self.service.validator.runner = StubChecks(cleanup=False)
        mapping = self.mapping(capacity=1)
        mapping["tasks"][0]["checks"] = [{"name": "uncertain", "argv": ["tool"]}]
        await self.start(mapping)
        await self.waiting(1)
        pool = self.service.pool
        assert pool is not None
        first = pool.coordinator._tasks()[0].task.id
        await self.answer(first)
        self.expected_hold = True
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        capacity = pool.coordinator.inspect()[2]
        self.assertTrue(capacity.cleanup_hold)
        self.assertEqual(capacity.occupied_sessions, 1)
        self.assertEqual(len(pool.handles), 1)

    async def test_shutdown_during_legacy_preparation_records_cleanup_without_launch(self) -> None:
        import threading

        entered, release = threading.Event(), threading.Event()
        original = self.service._prepare

        def blocked(*args: Any) -> Any:
            prepared = original(*args)
            entered.set()
            if not release.wait(5):
                raise TimeoutError("legacy preparation barrier expired")
            return prepared

        with patch.object(self.service, "_prepare", side_effect=blocked):
            submission = asyncio.create_task(
                self.service._start(str(uuid4()), {"spec": self.spec.to_mapping()})
            )
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                self.service.stopping.set()
            finally:
                release.set()
            response = await submission
        self.assertEqual(response["error"], "submission_rejected")
        assert self.service.job is not None
        await self.service.job
        self.assertIsNone(self.service.handle)
        run = self.db.connection.execute("SELECT id,state FROM runs").fetchone()
        self.assertEqual(run["state"], "cancelled")
        from ai_orchestrator.orchestration.reconciliation import Reconciliation

        replacement = Reconciliation(self.store, str(uuid4()))
        replacement.startup()
        self.assertFalse(replacement.records.has_holds())

    async def test_validation_retains_session_slot_until_check_cleanup(self) -> None:
        import threading

        from test_validation import StubChecks

        entered, release = threading.Event(), threading.Event()

        class BlockedChecks(StubChecks):
            def run(self, *args: Any, **kwargs: Any) -> Any:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("check barrier expired")
                return super().run(*args, **kwargs)

        self.service.validator.runner = BlockedChecks()
        mapping = self.mapping(capacity=1)
        mapping["tasks"][0]["checks"] = [{"name": "bounded", "argv": ["tool"]}]
        await self.start(mapping)
        await self.waiting(1)
        pool = self.service.pool
        assert pool is not None
        first = pool.coordinator._tasks()[0].task.id
        try:
            await self.answer(first)
            self.assertTrue(await asyncio.to_thread(entered.wait, 5))
            capacity = pool.coordinator.inspect()[2]
            self.assertEqual(capacity.occupied_sessions, 1)
            self.assertEqual(capacity.occupied_validations, 1)
            self.assertEqual(capacity.dispatch_slots, 0)
            self.assertEqual(pool.coordinator.reserve_ready(at=datetime.now(UTC)), ())
            self.assertEqual(len(pool.handles), 1)
        finally:
            release.set()
        await self.until(lambda: len(pool.handles) == 2)
        await self.waiting(1)
        self.assertEqual(self.store.tasks.get(first).state.value, "succeeded")

    async def test_shutdown_fences_admission_returning_late(self) -> None:
        import threading

        entered, release = threading.Event(), threading.Event()
        original = self.service._admit

        def blocked(*args: Any) -> UUID:
            entered.set()
            if not release.wait(5):
                raise TimeoutError("admission barrier expired")
            return original(*args)

        with patch.object(self.service, "_admit", side_effect=blocked):
            admission = asyncio.create_task(self.start())
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                self.service.stopping.set()
            finally:
                release.set()
            await admission
        pool = self.service.pool
        assert pool is not None and pool.cancellation is not None
        await asyncio.wait_for(asyncio.shield(pool.cancellation), 5)
        self.assertFalse(pool.handles)
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "cancelled")

    async def test_shutdown_deadline_keeps_cleanup_alive_and_status_available(self) -> None:
        await self.start()
        await self.waiting(2)
        entered, release = asyncio.Event(), asyncio.Event()

        async def blocked() -> None:
            entered.set()
            await release.wait()

        with (
            patch.object(self.service, "_shutdown_owned", side_effect=blocked),
            patch("ai_orchestrator.orchestration.supervisor.SHUTDOWN_SECONDS", 0.01),
        ):
            self.service.stopping.set()
            try:
                with self.assertRaises(TimeoutError):
                    await self.service._bounded_shutdown()
                self.assertTrue(entered.is_set())
                self.assertTrue(self.service.reconciliation_required)
                assert self.service.shutdown_job is not None
                self.assertFalse(self.service.shutdown_job.done())
                status = await self.service._dispatch(str(uuid4()), "status", {}, uuid4(), set())
                self.assertNotIn("error", status)
                self.assertTrue(
                    self.db.connection.execute(
                        "SELECT 1 FROM events WHERE kind='diagnostic' AND "
                        "json_extract(payload,'$.code')='shutdown_cleanup_unresolved'"
                    ).fetchone()
                )
            finally:
                release.set()
                assert self.service.shutdown_job is not None
                await self.service.shutdown_job

    async def test_cancel_during_backend_start_catches_handle_after_cancel_sweep(self) -> None:
        started = asyncio.Event()
        release = asyncio.Event()
        sweep_started = asyncio.Event()
        owned: list[PtyExecutionHandle] = []
        original_start = self.backend.start

        async def delayed_start(request: ExecutionRequest, **kwargs: Any) -> PtyExecutionHandle:
            handle = await original_start(request, **kwargs)
            owned.append(handle)
            started.set()
            await release.wait()
            return handle

        mapping = self.mapping(capacity=1)
        mapping["tasks"] = mapping["tasks"][:1]
        with patch.object(self.backend, "start", side_effect=delayed_start):
            await self.start(mapping)
            await asyncio.wait_for(started.wait(), 5)
            pool = self.service.pool
            assert pool is not None
            self.assertEqual(pool.handles, {})
            cancel_owned = pool._cancel_owned

            async def observed_sweep() -> None:
                sweep_started.set()
                await cancel_owned()

            with patch.object(pool, "_cancel_owned", side_effect=observed_sweep):
                pool.request_cancel()
                await sweep_started.wait()
                release.set()
                try:
                    assert pool.cancellation is not None
                    await asyncio.wait_for(asyncio.shield(pool.cancellation), 5)
                finally:
                    # Preserve live-handle authority even when testing a regression.
                    for handle in owned:
                        await handle.cancel("test cleanup")
        self.assertTrue(all(h.cleanup_confirmed for h in owned))
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 0)
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "cancelled")

    async def test_pre_submission_transient_retries_once_with_new_identities(self) -> None:
        import errno

        from ai_orchestrator.storage.history import inspect_run
        from ai_orchestrator.transport.pty import PtyTransport

        calls = 0

        def transport(*args: Any, **kwargs: Any) -> PtyTransport:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise OSError(errno.EAGAIN, "fixture transient allocation")
            return PtyTransport(*args, **kwargs)

        mapping = self.mapping(capacity=1)
        mapping["tasks"] = mapping["tasks"][:1]
        with patch("ai_orchestrator.orchestration.backend.PtyTransport", side_effect=transport):
            await self.start(mapping)
            await self.waiting(1)
            pool = self.service.pool
            assert pool is not None
            self.assertEqual(calls, 2)
            self.assertEqual(len(pool.handles), 2)
            first, second = list(pool.handles.values())
            self.assertNotEqual(first.owner.attempt_id, second.owner.attempt_id)
            self.assertNotEqual(first.session_id, second.session_id)
            self.assertNotEqual(first.request.workspace.id, second.request.workspace.id)
            self.assertEqual(
                first.request.workspace.base_commit, second.request.workspace.base_commit
            )
            self.assertEqual(first.request.profile, second.request.profile)
            failure = self.store.attempts.get(first.owner.attempt_id)
            self.assertEqual(failure.submission.value, "not_submitted")
            self.assertEqual(failure.state.value, "failed")
            ledger = self.db.connection.execute("SELECT * FROM startup_retries").fetchone()
            self.assertEqual(ledger["state"], "consumed")
            self.assertGreater(ledger["active_seconds"], 0)
            retries = inspect_run(self.store, pool.coordinator.run_id)["startup_retries"]
            assert isinstance(retries, list)
            self.assertEqual(len(retries), 1)
            await self.answer(second.owner.task_id)
            assert self.service.job is not None
            await asyncio.wait_for(asyncio.shield(self.service.job), 15)
            self.assertEqual(self.store.tasks.get(second.owner.task_id).state.value, "succeeded")
            history = self.store.events.list(
                pool.coordinator.run_id, attempt_id=second.owner.attempt_id
            )
            timing = [e.payload for e in history if isinstance(e.payload, ExecutionTimingObserved)]
            self.assertGreaterEqual(timing[0].active_seconds, ledger["active_seconds"])

    async def test_second_pre_submission_failure_exhausts_retry(self) -> None:
        import errno

        mapping = self.mapping(capacity=1)
        mapping["tasks"] = mapping["tasks"][:1]
        with patch(
            "ai_orchestrator.orchestration.backend.PtyTransport",
            side_effect=OSError(errno.EAGAIN, "fixture transient"),
        ) as transport:
            await self.start(mapping)
            assert self.service.job is not None
            await asyncio.wait_for(asyncio.shield(self.service.job), 15)
            self.assertEqual(transport.call_count, 2)
        pool = self.service.pool
        assert pool is not None
        self.assertEqual(pool.coordinator._tasks()[0].task.state.value, "failed")
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2
        )
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 0)

    async def test_failure_after_submission_intent_never_retries(self) -> None:
        import errno

        from ai_orchestrator.transport.pty import PtyTransport

        mapping = self.mapping(capacity=1)
        mapping["tasks"] = mapping["tasks"][:1]
        with patch.object(
            PtyTransport, "__enter__", side_effect=OSError(errno.EAGAIN, "after intent")
        ):
            await self.start(mapping)
            assert self.service.job is not None
            await asyncio.wait_for(asyncio.shield(self.service.job), 15)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM startup_retries").fetchone()[0], 0
        )
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )
        pool = self.service.pool
        assert pool is not None
        handle = next(iter(pool.handles.values()))
        self.assertEqual(
            self.store.attempts.get(handle.owner.attempt_id).submission.value, "unknown"
        )

    async def test_cancel_during_retry_backoff_never_consumes_authorization(self) -> None:
        import errno

        from ai_orchestrator.orchestration.retry import StartupRetries

        original = StartupRetries.authorize
        seen = asyncio.Event()

        def authorize(retries: StartupRetries, *args: Any, **kwargs: Any) -> bool:
            result = original(retries, *args, **kwargs)
            if result:
                seen.set()
            return result

        mapping = self.mapping(capacity=1)
        mapping["tasks"] = mapping["tasks"][:1]
        with (
            patch(
                "ai_orchestrator.orchestration.backend.PtyTransport",
                side_effect=OSError(errno.EAGAIN, "fixture transient"),
            ),
            patch.object(StartupRetries, "authorize", authorize),
        ):
            await self.start(mapping)
            await asyncio.wait_for(seen.wait(), 5)
            pool = self.service.pool
            assert pool is not None
            pool.request_cancel()
            assert pool.cancellation is not None
            await asyncio.wait_for(asyncio.shield(pool.cancellation), 10)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM startup_retries").fetchone()[0],
            "authorized",
        )

    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    spec: TaskSpec
    commit: str
    profile_id: UUID
    setUp = test_submission.SubmissionTests.setUp

    async def asyncSetUp(self) -> None:
        self.config = replace(
            self.config,
            clients=(
                replace(
                    self.config.clients[0],
                    tested_versions=(VERSION,),
                    capabilities=Capabilities(
                        completion=Support.SUPPORTED,
                        live_input=Support.SUPPORTED,
                        forced_cleanup=Support.SUPPORTED,
                    ),
                ),
            ),
        )
        self.scenarios: dict[str, str] = {}
        self.backend = PtyExecutionBackend(
            self.store,
            options=BackendOptions(grace_seconds=0.1, startup_seconds=2),
            adapter_factory=lambda request: ServiceAdapter(
                self.scenarios.get(str(request.task.id), "input-wait")
            ),
        )
        self.service = Supervisor(self.config, self.store, backend=self.backend)
        self.gate = patch("ai_orchestrator.orchestration.submission.validate_profile")
        self.gate.start()
        self.addCleanup(self.gate.stop)
        self.addAsyncCleanup(self.close)

    async def close(self) -> None:
        if self.service.pool is not None:
            # Uncertain cleanup tests restore their deliberate evidence before teardown.
            if getattr(self, "expected_hold", False):
                with self.assertRaises(RuntimeError):
                    await self.service.pool.close()
            else:
                await self.service.pool.close()
        if self.service.job is not None:
            await self.service.job
        await self.backend.aclose()

    def mapping(self, *, capacity: int = 2, dependent: bool = False) -> dict[str, Any]:
        tasks: list[dict[str, Any]] = [
            {"key": key, "brief": "fixture task", "artifact_paths": ["result.txt"]}
            for key in ("first", "second")
        ]
        if dependent:
            tasks.append(
                {
                    "key": "last",
                    "brief": "fixture task",
                    "artifact_paths": ["result.txt"],
                    "dependencies": ["first", "second"],
                }
            )
        return {
            "schema_version": 2,
            "goal": "Concurrent fixture",
            "repository": str(self.repo),
            "base_revision": "HEAD",
            "client_profile": "codex",
            "tasks": tasks,
            "limits": {"max_sessions": capacity},
        }

    async def start(self, mapping: dict[str, Any] | None = None) -> dict[str, Any]:
        result = await self.service._start(str(uuid4()), {"spec": mapping or self.mapping()})
        self.assertNotIn("error", result, result)
        payload = result["result"]
        assert isinstance(payload, dict)
        return payload

    async def until(self, predicate: Any) -> None:
        async with asyncio.timeout(10):
            while not predicate():
                await asyncio.sleep(0.01)

    async def waiting(self, count: int) -> None:
        await self.until(
            lambda: (
                self.db.connection.execute(
                    "SELECT count(*) FROM tasks WHERE state='waiting_for_input'"
                ).fetchone()[0]
                == count
            )
        )

    async def answer(self, task_id: UUID) -> None:
        pool = self.service.pool
        assert pool is not None
        request = next(
            r
            for r in self.store.inputs.pending(pool.coordinator.run_id)
            if r.owner.task_id == task_id
        )
        handle = pool.handles[request.owner.attempt_id]
        owner = uuid4()
        await handle.claim_input(request.id, owner)
        await handle.submit_input(UserInput(request.id, request.owner, owner, "continue"))

    async def test_overlap_unique_ownership_cancel_and_no_replay(self) -> None:
        identity = str(uuid4())
        mapping = self.mapping(dependent=True)
        admitted = await self.service._start(identity, {"spec": mapping})
        self.assertEqual(admitted, await self.service._start(identity, {"spec": mapping}))
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 2)
        self.assertEqual(len({h.request.workspace.path for h in pool.handles.values()}), 2)
        self.assertEqual(len({h.session_id for h in pool.handles.values()}), 2)
        self.assertEqual(len({h.request.workspace.branch for h in pool.handles.values()}), 2)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2
        )
        self.assertEqual(
            (await self.service._start(str(uuid4()), {"spec": mapping}))["error"], "busy"
        )
        response = await self.service._dispatch(
            str(uuid4()), "cancel", {"run_id": str(pool.coordinator.run_id)}, uuid4(), set()
        )
        self.assertNotIn("error", response)
        assert pool.cancellation is not None
        await pool.cancellation
        self.assertTrue(all(h.cleanup_confirmed for h in pool.handles.values()))
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 0)
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "cancelled")
        self.assertEqual(pool.coordinator.reserve_ready(at=datetime.now(UTC)), ())
        self.assertEqual((self.repo / "tracked.txt").read_text(), "committed\n")

    async def test_acceptance_does_not_finish_run_or_release_early_dependency(self) -> None:
        await self.start(self.mapping(dependent=True))
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        tasks = pool.coordinator._tasks()
        await self.answer(tasks[0].task.id)
        await self.until(lambda: self.store.tasks.get(tasks[0].task.id).state.value == "succeeded")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "running")
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2
        )
        await self.answer(tasks[1].task.id)
        await self.until(lambda: len(pool.handles) == 3)
        await self.waiting(1)
        await self.answer(tasks[2].task.id)
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        self.assertTrue(all(t.accepted for t in pool.coordinator._tasks()))
        self.assertEqual(pool.coordinator.inspect()[1].phase, "complete")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "succeeded")

    async def test_capacity_one_and_recorded_base_survives_source_advance(self) -> None:
        await self.start(self.mapping(capacity=1))
        await self.waiting(1)
        pool = self.service.pool
        assert pool is not None
        first = pool.coordinator._tasks()[0].task.id
        (self.repo / "new.txt").write_text("later commit")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-qm", "advance")
        await self.answer(first)
        await self.until(lambda: len(pool.handles) == 2)
        await self.waiting(1)
        for handle in pool.handles.values():
            self.assertEqual(handle.request.workspace.base_commit, self.commit)
            self.assertFalse((handle.request.workspace.path / "new.txt").exists())
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 1)

    async def test_replacement_supervisor_cannot_adopt_live_graph(self) -> None:
        await self.start()
        await self.waiting(2)
        replacement = Supervisor(self.config, self.store)
        self.assertTrue(replacement.reconciliation_required)
        self.assertEqual(
            (await replacement._start(str(uuid4()), {"spec": self.mapping()}))["error"],
            "reconciliation_required",
        )
        pool = self.service.pool
        assert pool is not None
        alien = Coordinator(self.store, pool.coordinator.run_id, uuid4())
        with self.assertRaises(OwnershipError):
            alien.reserve_ready(at=datetime.now(UTC))
        self.assertEqual(len(pool.handles), 2)

    async def test_independent_deadline_failure_keeps_other_session_observable(self) -> None:
        mapping = self.mapping()
        mapping["tasks"][0]["limits"] = {"active_seconds_per_task": 0.5}
        await self.start(mapping)
        pool = self.service.pool
        assert pool is not None
        first, second = (item.task.id for item in pool.coordinator._tasks())
        self.scenarios[str(first)] = "hang"
        await self.waiting(1)
        await self.until(lambda: self.store.tasks.get(first).state.value == "interrupted")
        self.assertEqual(self.store.tasks.get(second).state.value, "waiting_for_input")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "running")
        await self.answer(second)
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        self.assertEqual(self.store.tasks.get(second).state.value, "succeeded")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "interrupted")

    async def test_cancel_during_preparation_fences_launch_before_worker_returns(self) -> None:
        import threading

        await self.start()
        pool = self.service.pool
        assert pool is not None
        started, release = threading.Event(), threading.Event()
        prepare = pool._prepare

        def blocked(dispatch: Any) -> Any:
            started.set()
            if not release.wait(5):
                raise TimeoutError("test did not release preparation")
            return prepare(dispatch)

        with patch.object(pool, "_prepare", blocked):
            try:
                self.assertTrue(await asyncio.to_thread(started.wait, 5))
                response = await self.service._dispatch(
                    str(uuid4()), "cancel", {"run_id": str(pool.coordinator.run_id)}, uuid4(), set()
                )
                self.assertNotIn("error", response)
                self.assertFalse(pool.handles)
            finally:
                release.set()
            assert pool.cancellation is not None
            await asyncio.wait_for(asyncio.shield(pool.cancellation), 10)
        self.assertFalse(pool.handles)
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 0)
        self.assertTrue(all(t.task.state.value == "cancelled" for t in pool.coordinator._tasks()))

    async def test_output_burst_does_not_block_other_client_or_event_order(self) -> None:
        mapping = self.mapping()
        mapping["tasks"][0]["limits"] = {"transcript_bytes_per_session": 4096}
        await self.start(mapping)
        pool = self.service.pool
        assert pool is not None
        first, second = (item.task.id for item in pool.coordinator._tasks())
        self.scenarios[str(first)] = "output-burst"
        await self.waiting(1)
        await self.until(lambda: self.store.tasks.get(first).state.value == "succeeded")
        status = await self.service._dispatch(str(uuid4()), "status", {}, uuid4(), set())
        self.assertNotIn("error", status)
        self.assertEqual(self.store.tasks.get(second).state.value, "waiting_for_input")
        ids: list[int] = []
        cursor = 0
        while events := self.store.events.list(pool.coordinator.run_id, after_id=cursor, limit=32):
            ids.extend(e.id for e in events)
            cursor = events[-1].id
        self.assertEqual(ids, sorted(set(ids)))
        replay = self.store.events.list(
            pool.coordinator.run_id, after_id=ids[len(ids) // 2], limit=32
        )
        self.assertTrue(all(e.id > ids[len(ids) // 2] for e in replay))

    async def test_uncertain_cleanup_blocks_ready_task_with_a_free_slot(self) -> None:
        mapping = self.mapping()
        mapping["tasks"].append(
            {"key": "third", "brief": "fixture task", "artifact_paths": ["result.txt"]}
        )
        await self.start(mapping)
        pool = self.service.pool
        assert pool is not None
        first, _, third = (item.task.id for item in pool.coordinator._tasks())
        pool.coordinator.set_gates(
            third, handoffs_ready=False, clarification_resolved=True, at=datetime.now(UTC)
        )
        await self.waiting(2)
        await self.answer(first)
        await self.until(lambda: self.store.tasks.get(first).state.value == "succeeded")
        await self.until(lambda: pool.coordinator.inspect()[2].occupied_sessions == 1)
        first_handle = next(h for h in pool.handles.values() if h.owner.task_id == first)
        self.store.events.append(
            Observation(
                EventScope.for_attempt(first_handle.owner, first_handle.session_id),
                CleanupObserved(True, True, False),
                datetime.now(UTC),
                EventSource.ENGINE,
            )
        )
        self.expected_hold = True
        pool.coordinator.set_gates(
            third, handoffs_ready=True, clarification_resolved=True, at=datetime.now(UTC)
        )
        plan, _, capacity = pool.coordinator.inspect()
        self.assertTrue(capacity.cleanup_hold)
        self.assertEqual(capacity.occupied_sessions, 1)
        self.assertIn(third, plan.ready)
        self.assertEqual(plan.dispatch, ())
        # A supervisor wakeup consumes the same durable fence.
        await asyncio.sleep(0.05)
        self.assertEqual(len(pool.handles), 2)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2
        )

    async def test_lost_coordinator_authority_still_allows_owned_client_cancellation(self) -> None:
        await self.start()
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        pool.coordinator.lose_ownership(at=datetime.now(UTC))
        self.expected_hold = True
        response = await self.service._dispatch(
            str(uuid4()), "cancel", {"run_id": str(pool.coordinator.run_id)}, uuid4(), set()
        )
        self.assertNotIn("error", response)
        assert pool.cancellation is not None
        await asyncio.wait_for(asyncio.shield(pool.cancellation), 10)
        self.assertTrue(all(h.cleanup_confirmed for h in pool.handles.values()))
        self.assertTrue(pool.coordinator.inspect()[2].cleanup_hold)
        self.assertTrue(
            all(
                self.store.attempts.get(h.owner.attempt_id).state.value == "cancelled"
                for h in pool.handles.values()
            )
        )

    async def test_concurrent_container_scopes_and_portable_git_are_distinct(self) -> None:
        from ai_orchestrator.adapters.base import Invocation
        from ai_orchestrator.domain.models import ContainerSettings
        from ai_orchestrator.execution import ExecutionRequest
        from ai_orchestrator.transport.container import ContainerScope

        class Boundary(ContainerScope):
            """Controlled host fixture; exercises ownership without invoking Docker."""

            def verify_version(self, expected: str, workspace: Path) -> None:
                self.workspace = workspace

            def prepare(self, invocation: Invocation) -> Invocation:
                return invocation

            def close(self) -> bool:
                self.exit_code = 0
                self.removed = True
                return True

        scopes: list[Boundary] = []

        def boundary(request: ExecutionRequest, store: Store) -> ContainerScope:
            settings = request.profile.container
            assert settings is not None
            scope = Boundary(
                request.profile.executable,
                settings,
                store.db.paths.directory("containers") / str(request.session.id),
            )
            scopes.append(scope)
            return scope

        client = self.config.clients[0]
        self.config = replace(
            self.config,
            clients=(
                replace(
                    client,
                    container=ContainerSettings(
                        "sha256:" + "a" * 64,
                        Path("/engine.sock"),
                        str(Path(client.executable).resolve()),
                    ),
                ),
            ),
        )
        self.service.config = self.config
        self.backend.boundary_factory = boundary
        with patch("ai_orchestrator.adapters.codex_linux.validate_linux_profile"):
            await self.start()
            await self.waiting(2)
        self.assertEqual(len(scopes), 2)
        self.assertEqual(len({s.name for s in scopes}), 2)
        self.assertEqual(len({s.directory for s in scopes}), 2)
        self.assertEqual(len({s.workspace for s in scopes}), 2)
        for scope in scopes:
            self.assertTrue((scope.workspace / ".git").is_dir())
            self.assertFalse(
                (scope.workspace / ".git" / "objects" / "info" / "alternates").exists()
            )
        pool = self.service.pool
        assert pool is not None
        pool.request_cancel()
        assert pool.cancellation is not None
        await pool.cancellation
        self.assertTrue(all(s.removed for s in scopes))

    async def test_validation_cancellation_joins_check_and_fences_late_acceptance(self) -> None:
        import threading

        from test_validation import StubChecks

        from ai_orchestrator.domain.models import CheckResult, CheckStatus
        from ai_orchestrator.orchestration.checks import CheckExecution
        from ai_orchestrator.orchestration.submission import CheckSpec

        entered, exited = threading.Event(), threading.Event()

        class Waiting(StubChecks):
            def run(
                self,
                check: CheckSpec,
                workspace: Path,
                directory: Path,
                cancel: threading.Event,
                remaining_seconds: float,
            ) -> CheckExecution:
                entered.set()
                cancel.wait(5)
                exited.set()
                return CheckExecution(CheckResult(check.name, CheckStatus.UNKNOWN), True)

        self.service.validator.runner = Waiting()
        mapping = self.mapping()
        mapping["tasks"][0]["checks"] = [{"name": "fixture", "argv": ["fixture-check"]}]
        await self.start(mapping)
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        first = pool.coordinator._tasks()[0].task.id
        await self.answer(first)
        self.assertTrue(await asyncio.to_thread(entered.wait, 5))
        pool.request_cancel()
        assert pool.cancellation is not None
        await asyncio.wait_for(asyncio.shield(pool.cancellation), 10)
        self.assertTrue(exited.is_set())
        self.assertEqual(self.store.tasks.get(first).state.value, "cancelled")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "cancelled")
        self.assertEqual(pool.coordinator.inspect()[2].occupied_validations, 0)

    async def test_lost_authority_rejects_late_passing_validation(self) -> None:
        import threading

        from test_validation import StubChecks

        from ai_orchestrator.orchestration.checks import CheckExecution
        from ai_orchestrator.orchestration.submission import CheckSpec

        entered, release = threading.Event(), threading.Event()

        class Waiting(StubChecks):
            def run(
                self,
                check: CheckSpec,
                workspace: Path,
                directory: Path,
                cancel: threading.Event,
                remaining_seconds: float,
            ) -> CheckExecution:
                entered.set()
                if not release.wait(5):
                    raise TimeoutError("test did not release validation")
                return super().run(check, workspace, directory, cancel, remaining_seconds)

        self.service.validator.runner = Waiting()
        mapping = self.mapping()
        mapping["tasks"][0]["checks"] = [{"name": "fixture", "argv": ["fixture-check"]}]
        await self.start(mapping)
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        first = pool.coordinator._tasks()[0].task.id
        await self.answer(first)
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 5))
            pool.coordinator.lose_ownership(at=datetime.now(UTC))
            self.expected_hold = True
        finally:
            release.set()
        await self.until(lambda: self.store.tasks.get(first).state.value == "interrupted")
        self.assertFalse(pool.coordinator._tasks()[0].accepted)

    async def test_cancel_before_validation_worker_starts_requires_no_reconciliation(self) -> None:
        import threading

        await self.start()
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        entered, release = threading.Event(), threading.Event()
        validate = self.service.validator._validate

        def delayed(*args: Any) -> Any:
            entered.set()
            if not release.wait(5):
                raise TimeoutError("test did not release validation worker")
            return validate(*args)

        with patch.object(self.service.validator, "_validate", delayed):
            await self.answer(pool.coordinator._tasks()[0].task.id)
            try:
                self.assertTrue(await asyncio.to_thread(entered.wait, 5))
                pool.request_cancel()
            finally:
                release.set()
            assert pool.cancellation is not None
            await asyncio.wait_for(asyncio.shield(pool.cancellation), 10)
        self.assertFalse(pool.coordinator.inspect()[2].cleanup_hold)
        self.assertTrue(
            all(
                self.store.attempts.get(h.owner.attempt_id).state.value == "cancelled"
                for h in pool.handles.values()
            )
        )
        self.assertEqual(pool.coordinator.inspect()[2].occupied_validations, 0)
        self.assertEqual(pool.coordinator.inspect()[2].occupied_git, 0)
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "cancelled")

    async def test_routed_mixed_graph_retains_two_session_and_snapshot_fences(self) -> None:
        # Synthetic profile/parser gates exercise orchestration, not real support.
        second = replace(
            self.config.clients[0], id=uuid4(), name="claude-fixture", adapter_kind="claude"
        )
        self.config = replace(self.config, clients=(*self.config.clients, second))
        self.service.config = self.config
        original = self.mapping

        def routed(*, capacity: int = 2, dependent: bool = False) -> dict[str, Any]:
            mapping = original(capacity=capacity, dependent=dependent)
            mapping["schema_version"] = 3
            del mapping["client_profile"]
            mapping["client_candidates"] = ["claude-fixture", "codex"]
            mapping["tasks"][0]["client_profile"] = "codex"
            return mapping

        with (
            patch.object(self, "mapping", side_effect=routed),
            patch("ai_orchestrator.adapters.selection.verify_version"),
        ):
            await self.test_verified_two_producer_handoffs_are_isolated_and_excluded_from_review()
        pool = self.service.pool
        assert pool is not None
        profiles = [handle.request.profile.adapter_kind for handle in pool.handles.values()]
        self.assertEqual(profiles, ["codex", "claude", "claude"])
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "succeeded")

    async def test_verified_two_producer_handoffs_are_isolated_and_excluded_from_review(
        self,
    ) -> None:
        import json

        mapping = self.mapping(dependent=True)
        mapping["tasks"][2]["artifact_inputs"] = [
            {
                "dependency": key,
                "artifact": "result.txt",
                "input_path": f".ai-orchestrator-inputs/{key}.txt",
            }
            for key in ("first", "second")
        ]
        await self.start(mapping)
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        tasks = pool.coordinator._tasks()
        self.assertEqual(len(pool.handles), 2)
        from ai_orchestrator.orchestration.handoffs import Handoffs

        reservation = self.db.connection.execute(
            "SELECT id FROM dispatch_reservations WHERE task_id=?", (str(tasks[0].task.id),)
        ).fetchone()
        with self.assertRaises(ValueError):
            Handoffs(pool.coordinator).snapshot(pool.coordinator._dispatch(UUID(reservation[0])))
        await self.answer(tasks[0].task.id)
        await self.until(lambda: self.store.tasks.get(tasks[0].task.id).state.value == "succeeded")
        self.assertEqual(len(pool.handles), 2)
        await self.answer(tasks[1].task.id)
        await self.until(lambda: len(pool.handles) == 3)
        await self.waiting(1)
        consumer = next(h for h in pool.handles.values() if h.owner.task_id == tasks[2].task.id)
        for key in ("first", "second"):
            copy = consumer.request.workspace.path / f".ai-orchestrator-inputs/{key}.txt"
            self.assertEqual(copy.read_bytes(), b"Result: fixture task\n")
            copy.write_text("consumer modification")
        snapshots = self.db.connection.execute("SELECT * FROM handoff_snapshots").fetchall()
        self.assertEqual(len(snapshots), 2)
        for row in snapshots:
            self.assertEqual(
                self.db.paths.resolve(row["storage_path"]).read_bytes(), b"Result: fixture task\n"
            )
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM handoff_deliveries").fetchone()[0], 2
        )
        self.assertIn("producer_attempt", consumer.request.task.brief)
        await self.answer(tasks[2].task.id)
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        report = next(
            (self.config.state_dir / "validations" / str(consumer.owner.attempt_id)).glob(
                "*/untracked.json"
            )
        )
        inventory = json.loads(report.read_text())["files"]
        self.assertFalse(any(i["path"].startswith(".ai-orchestrator") for i in inventory))

    async def test_tampered_snapshot_prevents_consumer_launch(self) -> None:
        from ai_orchestrator.orchestration.clarification import Clarifications

        mapping = self.mapping(dependent=True)
        mapping["tasks"][2]["artifact_inputs"] = [
            {
                "dependency": "first",
                "artifact": "result.txt",
                "input_path": ".ai-orchestrator-inputs/first.txt",
            }
        ]
        await self.start(mapping)
        pool = self.service.pool
        assert pool is not None
        tasks = pool.coordinator._tasks()
        clarification = Clarifications(pool.coordinator)
        request = clarification.request(
            tasks[2].task.id, "Which context? No credentials.", at=datetime.now(UTC)
        )
        await self.waiting(2)
        await self.answer(tasks[0].task.id)
        await self.answer(tasks[1].task.id)
        await self.until(
            lambda: (
                self.db.connection.execute("SELECT count(*) FROM handoff_snapshots").fetchone()[0]
                == 2
            )
        )
        row = self.db.connection.execute(
            "SELECT storage_path FROM handoff_snapshots WHERE task_id=?",
            (str(tasks[0].task.id),),
        ).fetchone()
        self.db.paths.resolve(row[0]).write_text("tampered")
        owner = uuid4()
        clarification.claim(request, owner, at=datetime.now(UTC))
        clarification.respond(request, owner, "context", at=datetime.now(UTC))
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        self.assertEqual(len(pool.handles), 2)
        self.assertEqual(self.store.tasks.get(tasks[2].task.id).state.value, "failed")

    async def test_predispatch_clarification_reclaims_after_disconnect_and_applies_once(
        self,
    ) -> None:
        from ai_orchestrator.orchestration.clarification import Clarifications
        from ai_orchestrator.storage.history import inspect_run

        seen: dict[UUID, str] = {}

        def adapter(request: Any) -> ServiceAdapter:
            seen[request.task.id] = request.task.brief
            return ServiceAdapter("input-wait")

        self.backend.adapter_factory = adapter
        await self.start(self.mapping(capacity=1))
        pool = self.service.pool
        assert pool is not None
        task = pool.coordinator._tasks()[0].task
        clarifications = Clarifications(pool.coordinator)
        request = clarifications.request(
            task.id, "Choose report context; never send credentials.", at=datetime.now(UTC)
        )
        owner, other = uuid4(), uuid4()
        claims: set[UUID] = set()
        await self.service._dispatch(
            str(uuid4()),
            "claim",
            {"run_id": str(task.run_id), "request_id": str(request)},
            owner,
            claims,
        )
        with self.assertRaises(ValueError):
            clarifications.claim(request, other, at=datetime.now(UTC))
        self.assertTrue(inspect_run(self.store, task.run_id)["coordinator_requests"])
        await self.until(lambda: len(pool.handles) == 1)
        self.assertTrue(all(h.owner.task_id != task.id for h in pool.handles.values()))
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT 1 FROM attempts WHERE task_id=?", (str(task.id),)
            ).fetchone()
        )
        clarifications.release(request, owner, at=datetime.now(UTC))
        clarifications.claim(request, other, at=datetime.now(UTC))
        with self.assertRaises(ValueError):
            clarifications.respond(request, owner, "stale answer", at=datetime.now(UTC))
        await self.service._dispatch(
            str(uuid4()),
            "respond",
            {
                "run_id": str(task.run_id),
                "request_id": str(request),
                "content": "private task context",
            },
            other,
            set(),
        )
        with self.assertRaises(ValueError):
            clarifications.respond(request, other, "duplicate", at=datetime.now(UTC))
        await self.waiting(1)
        running = next(iter(pool.handles.values()))
        await self.answer(running.owner.task_id)
        await self.until(lambda: len(pool.handles) == 2)
        handle = next(h for h in pool.handles.values() if h.owner.task_id == task.id)
        await self.waiting(1)
        self.assertEqual(seen[task.id].count("private task context"), 1)
        self.assertNotIn("private task context", handle.request.task.brief)
        self.assertNotIn("private task context", str(inspect_run(self.store, task.run_id)))
        events = self.store.events.list(task.run_id)
        self.assertNotIn("private task context", str([e.to_dict() for e in events]))

    async def test_snapshot_aggregate_limit_blocks_consumer_and_preserves_producer_acceptance(
        self,
    ) -> None:
        mapping = self.mapping(dependent=True)
        mapping["tasks"][2]["artifact_inputs"] = [
            {
                "dependency": "first",
                "artifact": "result.txt",
                "input_path": ".ai-orchestrator-inputs/first.txt",
            }
        ]
        with patch("ai_orchestrator.orchestration.handoffs.MAX_TOTAL_BYTES", 1):
            await self.start(mapping)
            await self.waiting(2)
            pool = self.service.pool
            assert pool is not None
            tasks = pool.coordinator._tasks()
            await self.answer(tasks[0].task.id)
            await self.answer(tasks[1].task.id)
            assert self.service.job is not None
            await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        self.assertTrue(pool.coordinator._tasks()[0].accepted)
        self.assertTrue(pool.coordinator._tasks()[1].accepted)
        self.assertEqual(self.store.tasks.get(tasks[2].task.id).state.value, "blocked")
        self.assertEqual(len(pool.handles), 2)
        self.assertEqual(
            self.db.connection.execute(
                "SELECT reason FROM task_gates WHERE task_id=?", (str(tasks[2].task.id),)
            ).fetchone()[0],
            "handoff_unverifiable",
        )

    async def test_cancelling_context_wait_never_allocates_a_session(self) -> None:
        from ai_orchestrator.orchestration.clarification import Clarifications

        await self.start()
        pool = self.service.pool
        assert pool is not None
        clarifications = Clarifications(pool.coordinator)
        requests = [
            clarifications.request(
                item.task.id, "Required context; no credentials.", at=datetime.now(UTC)
            )
            for item in pool.coordinator._tasks()
        ]
        owner = uuid4()
        clarifications.claim(requests[0], owner, at=datetime.now(UTC))
        pool.request_cancel()
        assert pool.cancellation is not None
        await pool.cancellation
        with self.assertRaises(ValueError):
            clarifications.respond(requests[0], owner, "late context", at=datetime.now(UTC))
        self.assertFalse(pool.handles)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 0
        )

    async def test_pool_integrates_disjoint_edits_after_all_tasks_settle(self) -> None:
        await self.start()
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        for i, handle in enumerate(pool.handles.values()):
            (handle.request.workspace.path / f"edit-{i}.txt").write_text(f"edit {i}\n")
        for task in pool.coordinator._tasks():
            await self.answer(task.task.id)
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 15)
        record = self.db.connection.execute("SELECT * FROM integrations").fetchone()
        self.assertEqual(record["state"], "succeeded")
        root = Path(record["workspace_path"])
        self.assertEqual((root / "edit-0.txt").read_text(), "edit 0\n")
        self.assertEqual((root / "edit-1.txt").read_text(), "edit 1\n")
        self.assertEqual(pool.coordinator.inspect()[1].phase, "complete")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "succeeded")
        self.assertFalse((self.repo / "edit-0.txt").exists())

    async def test_cancel_during_integration_keeps_ipc_responsive_and_joins_git_worker(
        self,
    ) -> None:
        import threading

        from ai_orchestrator.orchestration.integration import Integration

        entered = threading.Event()
        release = threading.Event()
        original = Integration._git

        def blocked(owner: Integration, root: Path, *args: str, limit: int = 1048576) -> bytes:
            data = original(owner, root, *args, limit=limit)
            if args[0] == "apply":
                entered.set()
                if not release.wait(10):
                    raise RuntimeError("test Git barrier expired")
            return data

        with patch.object(Integration, "_git", blocked):
            try:
                await self.start()
                await self.waiting(2)
                pool = self.service.pool
                assert pool is not None
                for task in pool.coordinator._tasks():
                    await self.answer(task.task.id)
                self.assertTrue(await asyncio.to_thread(entered.wait, 10))
                self.assertEqual(pool.coordinator.inspect()[2].occupied_git, 1)
                response = await asyncio.wait_for(
                    self.service._dispatch(
                        str(uuid4()),
                        "cancel",
                        {"run_id": str(pool.coordinator.run_id)},
                        uuid4(),
                        set(),
                    ),
                    1,
                )
                self.assertNotIn("error", response)
            finally:
                release.set()
            assert pool.cancellation is not None
            await asyncio.wait_for(pool.cancellation, 10)
            assert self.service.job is not None
            await asyncio.wait_for(asyncio.shield(self.service.job), 10)
        record = self.db.connection.execute("SELECT * FROM integrations").fetchone()
        self.assertEqual(record["state"], "cancelled")
        self.assertEqual(record["checkpoint"], self.commit)
        self.assertEqual(pool.coordinator.inspect()[2].occupied_git, 0)
        self.assertTrue(all(task.accepted for task in pool.coordinator._tasks()))
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "cancelled")

    async def test_combined_failure_publishes_report_without_losing_task_success(self) -> None:
        import json

        from test_run_validation import Runner

        from ai_orchestrator.domain.models import CheckStatus

        self.service.validator.runner = Runner(CheckStatus.FAILED)
        mapping = self.mapping()
        mapping["combined_checks"] = [{"name": "combined", "argv": ["tool"]}]
        await self.start(mapping)
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        for task in pool.coordinator._tasks():
            await self.answer(task.task.id)
        assert self.service.job is not None
        await asyncio.wait_for(asyncio.shield(self.service.job), 15)
        self.assertTrue(all(t.accepted for t in pool.coordinator._tasks()))
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "failed")
        row = self.db.connection.execute("SELECT * FROM run_reports").fetchone()
        report = json.loads(self.db.paths.resolve(row["path"]).read_text())
        self.assertEqual(report["aggregate"]["phase"], "combined_checks")
        self.assertEqual(report["combined_checks"][0]["evidence"]["result"]["status"], "failed")

    async def test_combined_cancellation_is_responsive_and_joins_worker_before_report(self) -> None:
        import json
        import threading

        from ai_orchestrator.domain.models import CheckResult, CheckStatus
        from ai_orchestrator.orchestration.checks import CheckExecution
        from ai_orchestrator.orchestration.submission import CheckSpec

        entered = threading.Event()
        joined = threading.Event()

        class WaitingRunner:
            def run(
                self,
                check: CheckSpec,
                workspace: Path,
                directory: Path,
                cancel: threading.Event,
                remaining_seconds: float,
            ) -> CheckExecution:
                entered.set()
                if not cancel.wait(10):
                    raise RuntimeError("check cancellation barrier expired")
                joined.set()
                return CheckExecution(
                    CheckResult(check.name, CheckStatus.UNKNOWN),
                    True,
                    reason="validation_cancelled",
                )

        self.service.validator.runner = WaitingRunner()
        mapping = self.mapping()
        mapping["combined_checks"] = [{"name": "combined", "argv": ["tool"]}]
        await self.start(mapping)
        await self.waiting(2)
        pool = self.service.pool
        assert pool is not None
        for task in pool.coordinator._tasks():
            await self.answer(task.task.id)
        try:
            self.assertTrue(await asyncio.to_thread(entered.wait, 10))
            self.assertEqual(pool.coordinator.inspect()[2].occupied_validations, 1)
            response = await asyncio.wait_for(
                self.service._dispatch(
                    str(uuid4()),
                    "cancel",
                    {"run_id": str(pool.coordinator.run_id)},
                    uuid4(),
                    set(),
                ),
                1,
            )
            self.assertNotIn("error", response)
            assert pool.cancellation is not None
            await asyncio.wait_for(asyncio.shield(pool.cancellation), 10)
            self.assertTrue(joined.is_set())
            self.assertEqual(pool.coordinator.inspect()[2].occupied_validations, 0)
            report_row = self.db.connection.execute("SELECT * FROM run_reports").fetchone()
            report = json.loads(self.db.paths.resolve(report_row["path"]).read_text())
            self.assertEqual(report["aggregate"]["state"], "cancelled")
            self.assertTrue(report["report_is_final"])
            self.assertTrue(all(t.accepted for t in pool.coordinator._tasks()))
        finally:
            pool.integration_cancel.set()

    async def test_inspection_retains_slot_while_independent_worker_finishes(self) -> None:
        from fixtures.backend_adapter import ManualFixtureAdapter

        created: list[ExecutionRequest] = []

        def adapter(request: ExecutionRequest) -> ClientAdapter:
            created.append(request)
            return ManualFixtureAdapter() if len(created) == 1 else ServiceAdapter("complete")

        self.backend.adapter_factory = adapter
        await self.start(self.mapping(dependent=True))
        await self.until(
            lambda: (
                self.db.connection.execute(
                    "SELECT count(*) FROM tasks WHERE state='waiting_for_inspection'"
                ).fetchone()[0]
                == 1
            )
        )
        await self.until(
            lambda: (
                self.db.connection.execute(
                    "SELECT count(*) FROM tasks WHERE state='succeeded'"
                ).fetchone()[0]
                == 1
            )
        )
        pool = self.service.pool
        assert pool is not None
        await self.until(lambda: pool.coordinator.inspect()[1].phase == "pending_inspection")
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 1)
        self.assertEqual(pool.coordinator.inspect()[1].phase, "pending_inspection")
        self.assertEqual(len(pool.handles), 2)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2
        )
        pool.request_cancel()
        assert pool.cancellation is not None
        await pool.cancellation
        self.assertEqual(pool.coordinator.inspect()[2].occupied_sessions, 0)
        self.assertEqual(
            self.db.connection.execute(
                "SELECT count(*) FROM inspection_requests WHERE status='pending'"
            ).fetchone()[0],
            0,
        )
        self.assertFalse(
            any(t.accepted for t in pool.coordinator._tasks() if t.task.id == created[0].task.id)
        )
