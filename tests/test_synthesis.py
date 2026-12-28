"""Synthesis through the production role lifecycle and settled graph evidence."""

import asyncio
import json
from dataclasses import replace
from typing import Any
from unittest import TestCase
from unittest.mock import patch

import test_planned_run
from test_planner_execution import PlannerAdapter

from ai_orchestrator.domain.models import SessionRole
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.orchestration.submission import SpecificationError
from ai_orchestrator.orchestration.synthesis import (
    SynthesisExecution,
    prepare_synthesis,
    synthesis_context,
    validate_synthesis,
)
from ai_orchestrator.orchestration.workspaces import git


def narrative(context: dict[str, Any]) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "summary": "Model-authored account of supplied evidence.",
        "checkpoint": context["checkpoint"],
        "artifact_references": [r["reference"] for r in context["artifacts"]],
        "task_references": [r["reference"] for r in context["tasks"]],
        "check_references": [r["reference"] for r in context["checks"]],
        "limitations": context["limitations"],
        "unresolved_work": [],
    }


class SynthesisTests(test_planned_run.PlannedRunFixture):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        self.synthesis_contract = {"profile": "codex", "active_seconds": 5}
        self.goal_overrides = {"synthesis": self.synthesis_contract}
        self.scenario = "valid"
        self.context: dict[str, Any] = {}
        original = self.backend.adapter_factory

        def adapter(request: ExecutionRequest) -> Any:
            if request.task.role is not SessionRole.SYNTHESIS:
                return original(request)
            self.launched.append(request)
            self.context = json.loads(request.task.brief.splitlines()[-1])
            output = narrative(self.context)
            if self.scenario == "invented":
                output["artifact_references"] = ["artifact/invented"]
            fixture = PlannerAdapter(json.dumps(output).encode(), self.scenario)
            invocation = fixture.prepare(request)
            # The same stopped-writer fixtures exercise each role's declared artifact.
            return RoleAdapter(fixture, invocation)

        self.backend.adapter_factory = adapter

    async def execute(self) -> None:
        await self.start("validated")
        await self.answer_workers(2)
        await self.answer_workers(3)
        await asyncio.wait_for(asyncio.shield(self.job), 15)

    def row(self) -> Any:
        return self.db.connection.execute("SELECT * FROM run_syntheses").fetchone()

    async def test_success_uses_exact_checked_checkpoint_and_preserves_worker_evidence(
        self,
    ) -> None:
        await self.execute()
        synthesis = self.launched[-1]
        self.assertEqual(synthesis.task.role, SessionRole.SYNTHESIS)
        checked = self.db.connection.execute("SELECT * FROM run_validations").fetchone()
        self.assertEqual(synthesis.workspace.base_commit, checked["checkpoint"])
        self.assertNotEqual(synthesis.workspace.base_commit, self.commit)
        self.assertEqual(
            git(synthesis.workspace.path, "rev-parse", "HEAD").decode().strip(),
            checked["checkpoint"],
        )
        self.assertEqual(self.row()["state"], "succeeded")
        from ai_orchestrator.orchestration.recovery_git import inspect_workspace

        self.assertTrue(inspect_workspace(self.store, str(synthesis.workspace.id)))
        self.assertEqual(len(self.context["artifacts"]), 3)
        self.assertEqual(len(self.context["tasks"]), 3)
        self.assertTrue(self.context["checks"])
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "succeeded")
        report = self.db.connection.execute("SELECT path FROM run_reports").fetchone()[0]
        saved = json.loads(self.db.paths.resolve(report).read_text())
        self.assertEqual(saved["execution_outcome"]["state"], "succeeded")
        self.assertEqual(saved["synthesis"][0]["state"], "succeeded")
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM change_bundles").fetchone()[0], 3
        )
        with self.assertRaises(ValueError):
            await SynthesisExecution(
                self.config, self.store, self.backend, self.flow.coordinator
            ).run()

    async def test_invented_reference_fails_workflow_without_rejecting_accepted_code(self) -> None:
        self.scenario = "invented"
        await self.execute()
        self.assertEqual(self.row()["state"], "failed")
        self.assertIsNotNone(self.row()["artifact_path"])
        self.assertTrue(all(t.accepted for t in self.flow.coordinator._tasks()))
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM integrations").fetchone()[0], "succeeded"
        )
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM run_validations").fetchone()[0],
            "succeeded",
        )
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "failed")
        self.assertEqual(len(self.launched), 5)

    async def test_role_edit_is_rejected_and_never_integrated(self) -> None:
        self.scenario = "edit"
        await self.execute()
        self.assertEqual(self.row()["state"], "failed")
        self.assertEqual((self.repo / "tracked.txt").read_text(), "committed\n")
        integration = self.db.connection.execute(
            "SELECT workspace_path FROM integrations"
        ).fetchone()[0]
        from pathlib import Path

        self.assertEqual((Path(integration) / "tracked.txt").read_text(), "committed\n")

    async def test_timeout_preserves_execution_success(self) -> None:
        self.synthesis_contract["active_seconds"] = 0.3
        self.scenario = "hang"
        await self.execute()
        self.assertEqual(self.row()["state"], "failed")
        self.assertEqual(json.loads(self.row()["execution_outcome"])["state"], "succeeded")
        self.assertEqual(self.flow.coordinator._capacity().occupied_sessions, 0)

    async def test_cancel_during_synthesis_fences_output(self) -> None:
        self.scenario = "wait"
        await self.start("validated")
        await self.answer_workers(2)
        await self.answer_workers(3)
        await self.until(
            lambda: (
                self.flow.synthesis.handle is not None
                and any(
                    r.owner == self.flow.synthesis.handle.owner
                    for r in self.store.inputs.pending(self.flow.coordinator.run_id)
                )
            )
        )
        self.flow.request_cancel()
        await asyncio.wait_for(asyncio.shield(self.job), 15)
        self.assertIsNone(self.row()["artifact_path"])
        self.assertTrue(all(t.accepted for t in self.flow.coordinator._tasks()))
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "cancelled")

    async def test_failed_combined_checks_are_labelled_partial_evidence(self) -> None:
        from test_planned_run import GraphChecks

        from ai_orchestrator.domain.models import CheckStatus

        original = GraphChecks.run

        def failed(*args: Any, **kwargs: Any) -> Any:
            result = original(*args, **kwargs)
            return replace(
                result, result=replace(result.result, status=CheckStatus.FAILED, exit_code=1)
            )

        with patch.object(GraphChecks, "run", new=failed):
            await self.execute()
        self.assertEqual(self.row()["state"], "succeeded")
        self.assertEqual(self.context["validation"]["state"], "failed")
        self.assertEqual(self.context["checks"][0]["evidence"]["result"]["status"], "failed")
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "failed")

    async def test_missing_checkpoint_skips_synthesis_without_falling_back_to_base(self) -> None:
        with patch(
            "ai_orchestrator.orchestration.synthesis.bounded_git", side_effect=ValueError("missing")
        ):
            await self.execute()
        self.assertEqual(self.row()["state"], "skipped")
        self.assertEqual(self.row()["reason"], "integration_checkpoint_unavailable")
        self.assertEqual(len(self.launched), 4)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "failed")

    async def test_context_bounds_and_unavailable_artifacts_are_explicit(self) -> None:
        await self.execute()
        row = self.db.connection.execute("SELECT * FROM handoff_snapshots LIMIT 1").fetchone()
        self.db.paths.resolve(row["storage_path"]).unlink()
        context, reason = synthesis_context(self.flow.planning)
        self.assertIsNone(reason)
        self.assertEqual(context["omitted_items"], 1)
        self.assertTrue(context["limitations"])
        self.assertEqual(len(context["artifacts"]), 2)
        self.assertLessEqual(len(json.dumps(context).encode()), 32 * 1024)
        self.assertFalse(prepare_synthesis(self.config, self.flow.coordinator))

    async def test_context_cap_explicitly_omits_evidence(self) -> None:
        self.goal_overrides["planning_limits"] = {"context_bytes": 1500}
        await self.execute()
        self.assertEqual(self.row()["state"], "succeeded")
        self.assertGreater(self.context["omitted_items"], 0)
        self.assertTrue(self.context["limitations"])
        self.assertLessEqual(len(self.row()["context"].encode()), 1500)

    async def test_context_too_small_skips_launch_and_marks_workflow_incomplete(self) -> None:
        self.goal_overrides["planning_limits"] = {"context_bytes": 0}
        await self.execute()
        self.assertEqual(self.row()["state"], "skipped")
        self.assertEqual(self.row()["reason"], "synthesis_context_invalid")
        self.assertEqual(len(self.launched), 4)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "failed")

    async def test_conflicted_integration_uses_last_recorded_checkpoint(self) -> None:
        from test_planned_run import GraphWorker

        original = GraphWorker.prepare

        def conflict(worker: GraphWorker, request: ExecutionRequest) -> Any:
            invocation = original(worker, request)
            args = list(invocation.arguments)
            output = request.task.criteria.artifact_paths[0]
            args[-1] = args[-1].replace(
                "emit('completed')",
                f"Path('tracked.txt').write_text({output!r})\nemit('completed')",
            )
            return replace(invocation, arguments=tuple(args))

        with patch.object(GraphWorker, "prepare", new=conflict):
            await self.execute()
        self.assertEqual(self.row()["state"], "succeeded")
        self.assertEqual(self.context["integration"]["state"], "conflicted")
        self.assertEqual(self.context["validation"]["state"], "failed")
        self.assertEqual(self.launched[-1].workspace.base_commit, self.row()["checkpoint"])
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "failed")

    async def test_capture_crash_is_inventoried_and_never_replayed(self) -> None:
        from ai_orchestrator.orchestration.reconciliation import Reconciliation

        with patch(
            "ai_orchestrator.orchestration.synthesis._publish", side_effect=OSError("crash")
        ):
            await self.execute()
        self.assertEqual(self.row()["state"], "failed")
        pending = self.db.connection.execute(
            "SELECT * FROM planning_operations WHERE kind='synthesis_capture'"
        ).fetchone()
        self.assertEqual(pending["state"], "intent")
        recovery = Reconciliation(self.store, "replacement-supervisor")
        self.assertTrue(recovery.startup())
        self.assertTrue(
            self.db.connection.execute(
                "SELECT 1 FROM recovery_records WHERE resource_kind='planning_operations' "
                "AND resource_id=?",
                (pending["id"],),
            ).fetchone()
        )
        replacement = SynthesisExecution(
            self.config, self.store, self.backend, self.flow.coordinator
        )
        with self.assertRaises((ValueError, RuntimeError)):
            await replacement.run()
        self.assertEqual(len(self.launched), 5)
        self.assertTrue(all(t.accepted for t in self.flow.coordinator._tasks()))

    async def test_pending_synthesis_restart_blocks_new_role(self) -> None:
        from ai_orchestrator.orchestration.reconciliation import Reconciliation

        original = SynthesisExecution.run

        async def restart(role: SynthesisExecution) -> Any:
            self.assertTrue(Reconciliation(self.store, "new-supervisor").startup())
            with self.assertRaises(RuntimeError):
                await original(role)
            return None

        with patch.object(SynthesisExecution, "run", new=restart):
            await self.execute()
        self.assertEqual(len(self.launched), 4)
        self.assertTrue(
            self.db.connection.execute(
                "SELECT 1 FROM recovery_records WHERE resource_kind='run_syntheses'"
            ).fetchone()
        )
        self.assertTrue(all(t.accepted for t in self.flow.coordinator._tasks()))

    async def test_unresolved_cleanup_skips_synthesis(self) -> None:
        from ai_orchestrator.orchestration.pool import RunPool

        original = RunPool._integrate

        def uncertain(pool: RunPool) -> bool:
            original(pool)
            return False

        with patch.object(RunPool, "_integrate", new=uncertain):
            await self.execute()
        self.assertIsNone(self.row())
        self.assertEqual(len(self.launched), 4)
        self.assertTrue(self.flow.coordinator._capacity().cleanup_hold)
        self.assertEqual(self.store.runs.get(self.flow.coordinator.run_id).state.value, "running")

    async def test_phase_six_migration_preserves_review_and_offline_history(self) -> None:
        from ai_orchestrator.storage.database import Database
        from ai_orchestrator.storage.history import inspect_run
        from ai_orchestrator.storage.repositories import Store

        await self.start()
        self.flow.request_cancel()
        await self.job
        task = self.store.tasks.get(self.launched[0].task.id)
        envelope = self.flow.planning.records.get(self.flow.coordinator.run_id)["envelope"]
        self.db.connection.executescript(
            "DROP TABLE run_syntheses; DELETE FROM schema_migrations WHERE version=15; "
            "PRAGMA user_version=14;"
        )
        with Database(self.config.state_dir, read_only=True) as old:
            self.assertEqual(old.connection.execute("PRAGMA user_version").fetchone()[0], 14)
            self.assertTrue(inspect_run(Store(old), self.flow.coordinator.run_id))
        with Database(self.config.state_dir) as upgraded:
            self.assertEqual(Store(upgraded).tasks.get(task.id), task)
            self.assertEqual(
                upgraded.connection.execute("SELECT envelope FROM planning_runs").fetchone()[0],
                envelope,
            )
            self.assertEqual(upgraded.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(
                upgraded.connection.execute("SELECT count(*) FROM run_syntheses").fetchone()[0], 0
            )

    async def test_context_replacement_cannot_change_saved_role_provenance(self) -> None:
        from ai_orchestrator.orchestration.synthesis import sha

        original = SynthesisExecution._validate

        def changed(role: SynthesisExecution, *args: Any) -> None:
            context = json.loads(self.row()["context"])
            context["limitations"].append("Changed after launch")
            raw = json.dumps(context).encode()
            self.db.connection.execute(
                "UPDATE run_syntheses SET context=?,context_digest=?",
                (raw.decode(), sha(raw)),
            )
            original(role, *args)

        with patch.object(SynthesisExecution, "_validate", new=changed):
            await self.execute()
        self.assertEqual(self.row()["state"], "failed")
        self.assertTrue(all(t.accepted for t in self.flow.coordinator._tasks()))


class RoleAdapter:
    def __init__(self, fixture: Any, invocation: Any) -> None:
        self.fixture, self.invocation = fixture, invocation

    def prepare(self, request: ExecutionRequest) -> Any:
        args = list(self.invocation.arguments)
        args[-1] = args[-1].replace("'proposal.json'", "'synthesis.json'")
        return replace(self.invocation, arguments=tuple(args))

    def __getattr__(self, name: str) -> Any:
        return getattr(self.fixture, name)


class SynthesisContractTests(TestCase):
    def test_exact_references_schema_and_bounds(self) -> None:
        context = {
            "checkpoint": "a" * 40,
            "tasks": [{"reference": "task/id/digest"}],
            "artifacts": [],
            "checks": [],
            "limitations": [],
        }
        output = narrative(context)
        raw = json.dumps(output).encode()
        validate_synthesis(raw, context, 131072)
        for changes in (
            {"checkpoint": "b" * 40},
            {"task_references": ["task/id/stale"]},
            {"artifact_references": ["unknown"]},
            {"schema_version": True},
            {"commands": ["repair"]},
            {"limitations": "none"},
        ):
            with self.subTest(changes=changes), self.assertRaises(SpecificationError):
                validate_synthesis(json.dumps(output | changes).encode(), context, 131072)
        for bad in (
            b'{"summary":"a","summary":"b"}',
            b'{"nested":' + b"[" * 50 + b"]" * 50 + b"}",
            raw,
        ):
            with self.assertRaises(SpecificationError):
                validate_synthesis(bad, context, 32)
