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

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import CleanupObserved, EventScope, EventSource, Observation
from ai_orchestrator.domain.models import Capabilities, Support
from ai_orchestrator.execution import UserInput
from ai_orchestrator.orchestration.backend import BackendOptions, PtyExecutionBackend
from ai_orchestrator.orchestration.coordinator import Coordinator, OwnershipError
from ai_orchestrator.orchestration.submission import TaskSpec
from ai_orchestrator.orchestration.supervisor import Supervisor
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store


class PoolTests(IsolatedAsyncioTestCase):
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
        self.assertEqual(pool.coordinator.inspect()[1].phase, "integration")
        self.assertEqual(self.store.runs.get(pool.coordinator.run_id).state.value, "running")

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
