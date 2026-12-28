"""Generated graphs through exact review and the production worker/integration path."""

import asyncio
import json
import sys
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest import IsolatedAsyncioTestCase
from unittest.mock import patch
from uuid import uuid4

import test_submission
from fixtures.backend_adapter import BackendFakeAdapter
from test_planner_execution import PlannerAdapter
from test_validation import StubChecks

from ai_orchestrator.adapters.base import ClientAdapter, Invocation
from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.models import Capabilities, SessionRole, Support
from ai_orchestrator.execution import ExecutionRequest, UserInput
from ai_orchestrator.orchestration.backend import BackendOptions, PtyExecutionBackend
from ai_orchestrator.orchestration.checks import CheckExecution
from ai_orchestrator.orchestration.coordinator import Coordinator
from ai_orchestrator.orchestration.plan_acceptance import admit_goal
from ai_orchestrator.orchestration.planned_run import PlannedRun
from ai_orchestrator.orchestration.planning import parse_goal
from ai_orchestrator.orchestration.submission import FINAL_MESSAGE, CheckSpec
from ai_orchestrator.orchestration.validation import ResultValidator
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import StaleRecord, Store


class GraphWorker(BackendFakeAdapter):
    def __init__(self) -> None:
        super().__init__("input-wait")

    def prepare(self, request: ExecutionRequest) -> Invocation:
        self.request = request
        output = request.task.criteria.artifact_paths[0]
        program = f"""
import json
from pathlib import Path
def emit(event):
    print(json.dumps({{'event':event,'id':'1'}}),flush=True)
emit('ready'); emit('submitted'); emit('input_request')
input(); emit('resumed')
assert Path('tracked.txt').read_text() == 'committed\\n'
if {output!r} == 'result.txt':
    assert Path('.ai-orchestrator-inputs/left.txt').read_text() == 'left.txt'
    assert Path('.ai-orchestrator-inputs/right.txt').read_text() == 'right.txt'
Path({output!r}).write_text({output!r})
Path({FINAL_MESSAGE!r}).write_text('Declared artifact written.')
emit('completed')
"""
        return Invocation(
            request.profile.executable,
            ("-u", "-c", program),
            request.workspace.path,
            request.session.size,
        )


class GraphChecks(StubChecks):
    def run(
        self,
        check: CheckSpec,
        workspace: Path,
        directory: Path,
        cancel: threading.Event,
        remaining_seconds: float,
    ) -> CheckExecution:
        # Deterministic trusted check fixture; does not establish host sandbox support.
        for name in ("left.txt", "right.txt", "result.txt"):
            if (workspace / name).read_text() != name:
                raise AssertionError("combined checkpoint is missing a worker output")
        return super().run(check, workspace, directory, cancel, remaining_seconds)


class PlannedRunFixture(IsolatedAsyncioTestCase):
    config: AppConfig
    store: Store
    db: Database
    repo: Path
    root: Path
    commit: str
    setUp = test_submission.SubmissionTests.setUp

    async def asyncSetUp(self) -> None:
        capabilities = Capabilities(
            completion=Support.SUPPORTED,
            live_input=Support.SUPPORTED,
            forced_cleanup=Support.SUPPORTED,
        )
        self.config = replace(
            self.config, clients=(replace(self.config.clients[0], capabilities=capabilities),)
        )
        for target, value in (
            ("ai_orchestrator.adapters.selection.verify_version", None),
            ("ai_orchestrator.adapters.codex_profile.OBSERVED_CAPABILITIES", capabilities),
        ):
            gate = patch(target, value) if value is not None else patch(target)
            gate.start()
            self.addCleanup(gate.stop)
        self.raw = json.dumps(
            {
                "schema_version": 1,
                "tasks": [
                    {"key": key, "brief": "Write " + key, "artifact_paths": [key + ".txt"]}
                    for key in ("left", "right")
                ]
                + [
                    {
                        "key": "consumer",
                        "brief": "Consume both artifacts",
                        "artifact_paths": ["result.txt"],
                        "dependencies": ["left", "right"],
                        "artifact_inputs": [
                            {
                                "dependency": key,
                                "artifact": key + ".txt",
                                "input_path": ".ai-orchestrator-inputs/" + key + ".txt",
                            }
                            for key in ("left", "right")
                        ],
                    }
                ],
            }
        ).encode()
        self.launched: list[ExecutionRequest] = []
        self.goal_overrides: dict[str, Any] = {}

        def adapter(request: ExecutionRequest) -> ClientAdapter:
            self.launched.append(request)
            return (
                PlannerAdapter(self.raw)
                if request.task.role is SessionRole.PLANNER
                else (GraphWorker())
            )

        self.backend = PtyExecutionBackend(
            self.store, adapter_factory=adapter, options=BackendOptions(grace_seconds=0.1)
        )
        self.addAsyncCleanup(self.backend.aclose)

    async def start(self, mode: str = "review") -> None:
        check = {
            "name": "exists",
            "argv": [
                sys.executable,
                "-c",
                "from pathlib import Path; assert Path('result.txt').is_file()",
            ],
        }
        goal = parse_goal(
            {
                "schema_version": 4,
                "goal": "Produce two artifacts and consume both",
                "repository": str(self.repo),
                "base_revision": "HEAD",
                "allowed_profiles": ["codex"],
                "planner": {"profile": "codex"},
                **self.goal_overrides,
                "requirements": {"forced_cleanup": False},
                "acceptance_mode": mode,
                "checks": [check],
                "combined_checks": ["exists"],
            },
            base_dir=self.root,
        )
        owner = uuid4()
        run = admit_goal(goal, self.config, self.store, request_id=uuid4(), owner_id=owner)
        self.flow = PlannedRun(
            self.config,
            self.store,
            self.backend,
            ResultValidator(self.store, runner=GraphChecks()),
            Coordinator(self.store, run.id, owner),
        )
        self.job = asyncio.create_task(self.flow.run())
        self.addAsyncCleanup(self.close)
        await asyncio.wait_for(self.flow.review_ready.wait(), 10)
        assert self.flow.proposal_id is not None
        self.proposal = self.flow.planning.review(self.flow.proposal_id)

    async def close(self) -> None:
        if not self.job.done():
            self.flow.request_cancel()
        await asyncio.wait_for(asyncio.shield(self.job), 15)

    async def until(self, predicate: Any) -> None:
        async with asyncio.timeout(10):
            while not predicate():
                await asyncio.sleep(0.01)

    def accept(self) -> None:
        assert self.flow.proposal_id is not None
        self.flow.accept(
            self.flow.proposal_id, 1, str(self.proposal["digest"]), operator="fixture-user"
        )

    async def answer_workers(self, count: int) -> None:
        await self.until(
            lambda: self.flow.pool is not None and len(self.flow.pool.handles) == count
        )
        assert self.flow.pool is not None
        handles = list(self.flow.pool.handles.values())
        for handle in handles:
            if self.store.attempts.get(handle.owner.attempt_id).state.value == "succeeded":
                continue
            await self.until(
                lambda handle=handle: any(
                    r.owner == handle.owner
                    for r in self.store.inputs.pending(self.flow.coordinator.run_id)
                )
            )
            request = next(
                r
                for r in self.store.inputs.pending(self.flow.coordinator.run_id)
                if r.owner == handle.owner
            )
            owner = uuid4()
            await handle.claim_input(request.id, owner)
            await handle.submit_input(UserInput(request.id, request.owner, owner, "continue"))


class PlannedRunTests(PlannedRunFixture):
    async def test_review_then_overlap_handoffs_integration_and_combined_checks(self) -> None:
        source = git(self.repo, "status", "--porcelain=v1", "-z")
        await self.start()
        self.assertEqual(len(self.launched), 1)
        self.assertIsNone(self.flow.pool)
        capacity = self.flow.coordinator._capacity()
        self.assertEqual(capacity.occupied_sessions, 0)
        self.assertEqual(capacity.dispatch_slots, 2)
        self.assertEqual(self.proposal["phase"], "proposal_review")
        graph = self.proposal["graph"]
        assert isinstance(graph, dict)
        self.assertEqual(len(graph["tasks"]), 3)
        self.assertIn("selections", self.proposal)
        self.accept()
        self.accept()
        await self.answer_workers(2)
        await self.answer_workers(3)
        await asyncio.wait_for(asyncio.shield(self.job), 15)
        self.assertEqual(len(self.launched), 4)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "succeeded")
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM handoff_deliveries").fetchone()[0], 2
        )
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM run_validations").fetchone()[0],
            "succeeded",
        )
        self.assertTrue(all(r.workspace.base_commit == self.commit for r in self.launched))
        self.assertEqual(source, git(self.repo, "status", "--porcelain=v1", "-z"))
        with self.assertRaises(ValueError):
            await self.flow.run()

    async def test_rejection_launches_no_workers(self) -> None:
        await self.start()
        assert self.flow.proposal_id is not None
        self.flow.reject(
            self.flow.proposal_id, 1, str(self.proposal["digest"]), operator="fixture-user"
        )
        await self.job
        self.assertEqual(len(self.launched), 1)
        self.assertIsNone(self.flow.pool)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "cancelled")

    async def test_cancel_review_fences_late_acceptance(self) -> None:
        await self.start()
        self.flow.request_cancel()
        with self.assertRaises(ValueError):
            self.accept()
        await self.job
        self.assertEqual(len(self.launched), 1)

    async def test_cancel_after_acceptance_before_dispatch_releases_run(self) -> None:
        await self.start()
        self.accept()
        self.flow.request_cancel()
        await asyncio.wait_for(asyncio.shield(self.job), 15)
        self.assertEqual(len(self.launched), 1)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "cancelled")

    async def test_stale_review_and_unauthorized_automatic_acceptance(self) -> None:
        await self.start()
        assert self.flow.proposal_id is not None
        with self.assertRaises(StaleRecord):
            self.flow.accept(
                self.flow.proposal_id, 0, str(self.proposal["digest"]), operator="user"
            )
        with self.assertRaises(ValueError):
            self.flow.accept(
                self.flow.proposal_id,
                1,
                str(self.proposal["digest"]),
                operator="supervisor",
                automatic=True,
            )
        self.assertFalse(self.flow.decision.is_set())
        self.assertEqual(len(self.launched), 1)

    async def test_explicit_validated_mode_dispatches_without_review_decision(self) -> None:
        await self.start("validated")
        await self.answer_workers(2)
        await self.answer_workers(3)
        await asyncio.wait_for(asyncio.shield(self.job), 15)
        assert self.flow.proposal_id is not None
        row = self.flow.planning.records.proposal(
            self.flow.coordinator.run_id, self.flow.proposal_id
        )
        self.assertTrue(json.loads(row["decision_evidence"])["automatic"])
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "succeeded")

    async def test_profile_drift_after_acceptance_fails_without_reselection(self) -> None:
        await self.start()
        self.accept()
        assert self.flow.pool is not None
        self.flow.pool.config = replace(
            self.config, clients=(replace(self.config.clients[0], arguments=("changed",)),)
        )
        await asyncio.wait_for(asyncio.shield(self.job), 15)
        self.assertEqual(len(self.launched), 1)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "failed")
