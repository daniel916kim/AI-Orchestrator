"""Combined validation must never turn individual acceptance into implicit run success."""

import json
import threading
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch

import test_integration
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.domain.models import CheckResult, CheckStatus
from ai_orchestrator.orchestration.checks import CheckExecution
from ai_orchestrator.orchestration.coordinator import OwnershipError
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.orchestration.submission import CheckSpec
from ai_orchestrator.storage.database import Database


class Runner:
    def __init__(self, status: CheckStatus = CheckStatus.PASSED) -> None:
        self.status = status
        self.calls = 0
        self.mutate = self.cancel = self.raise_error = False
        self.cleanup = True

    def run(
        self,
        check: CheckSpec,
        workspace: Path,
        directory: Path,
        cancel: threading.Event,
        remaining_seconds: float,
    ) -> CheckExecution:
        self.calls += 1
        if self.raise_error:
            raise RuntimeError("interrupted check")
        if self.cancel:
            cancel.set()
        if self.mutate:
            (workspace / "tracked.txt").write_text("check mutation")
        return CheckExecution(
            CheckResult(
                check.name,
                self.status,
                0 if self.status is CheckStatus.PASSED else 1,
                check.expected_exit_code,
            ),
            self.cleanup,
        )


class RunValidationTests(test_integration.IntegrationFixture):
    def setup_graph(self, *, conflict: bool = False, failed: bool = False) -> RunValidator:
        checks: list[dict[str, object]] = [
            {"name": "combined", "argv": ["tool", "--verify"], "timeout_seconds": 5},
            {"name": "second", "argv": ["tool", "--verify"], "timeout_seconds": 5},
        ]
        coordinator, dispatches = self.graph(2, checks)
        self.accept(coordinator, dispatches[0], {"tracked.txt": b"first\n"})
        if failed:
            coordinator.finish(
                dispatches[1].id, cleanup_confirmed=True, failure="failed", at=datetime.now(UTC)
            )
        else:
            self.accept(
                coordinator, dispatches[1], {"tracked.txt" if conflict else "new.txt": b"second\n"}
            )
        self.integrate(coordinator)
        self.runner = Runner()
        return RunValidator(coordinator, threading.Event(), self.runner)

    def report(self, validator: RunValidator) -> dict[str, Any]:
        validator.validate()
        report = json.loads(validator.publish().read_text())
        assert isinstance(report, dict)
        return report

    def test_success_binds_commands_tree_report_and_preserves_source(self) -> None:
        validator = self.setup_graph()
        before = self.snapshot_source()
        self.assertEqual(validator.coordinator.inspect()[1].phase, "combined_checks")
        report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "succeeded")
        self.assertEqual(self.runner.calls, 2)
        row = self.db.connection.execute("SELECT * FROM run_validations").fetchone()
        self.assertEqual(row["checkpoint"], self.record()["checkpoint"])
        self.assertIsNotNone(row["tree"])
        for item in report["combined_checks"]:
            self.assertEqual(item["evidence"]["tree"], row["tree"])
            self.assertEqual(item["definition"]["argv"], ["tool", "--verify"])
        self.assertEqual(self.snapshot_source(), before)
        path = validator.publish()
        self.assertEqual(path, validator.directory / "report.json")
        with self.assertRaises(OwnershipError):
            validator.validate()
        self.assertEqual(self.runner.calls, 2)

    def test_failing_combined_check_preserves_all_task_acceptances(self) -> None:
        validator = self.setup_graph()
        self.runner.status = CheckStatus.FAILED
        report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "failed")
        self.assertEqual(self.record()["state"], "succeeded")
        self.assertTrue(all(t.accepted for t in validator.coordinator._tasks()))
        self.assertEqual(self.runner.calls, 2)

    def test_conflict_and_partial_preview_skip_every_combined_check(self) -> None:
        validator = self.setup_graph(conflict=True)
        report = self.report(validator)
        self.assertEqual(self.runner.calls, 0)
        self.assertEqual(report["aggregate"]["state"], "failed")
        self.assertTrue(all(t.accepted for t in validator.coordinator._tasks()))
        self.assertTrue(report["unapplied_attempts"])
        for row in self.db.connection.execute("SELECT evidence FROM combined_check_results"):
            evidence = json.loads(row[0])
            self.assertEqual(evidence["result"]["status"], "skipped")
            self.assertEqual(evidence["reason"], "integration_conflicted")

    def test_dependency_failure_report_retains_partial_preview(self) -> None:
        validator = self.setup_graph(failed=True)
        report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "failed")
        self.assertEqual(self.runner.calls, 0)
        self.assertTrue(validator.coordinator._tasks()[0].accepted)
        self.assertEqual(self.record()["state"], "partial")

    def test_cancellation_skips_checks_and_retains_accepted_results(self) -> None:
        validator = self.setup_graph()
        validator.coordinator.cancel(at=datetime.now(UTC))
        validator.cancel.set()
        report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "cancelled")
        self.assertEqual(self.runner.calls, 0)
        self.assertTrue(all(t.accepted for t in validator.coordinator._tasks()))

    def test_mid_check_cancellation_joins_then_skips_remaining(self) -> None:
        validator = self.setup_graph()
        self.runner.cancel = True
        report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "cancelled")
        self.assertEqual(self.runner.calls, 1)

    def test_mutation_and_runner_interruption_prevent_success_and_replay(self) -> None:
        validator = self.setup_graph()
        self.runner.mutate = True
        report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "running")
        self.assertTrue(validator.coordinator.inspect()[2].cleanup_hold)
        self.assertTrue(all(t.accepted for t in validator.coordinator._tasks()))
        self.assertEqual(self.runner.calls, 1)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM combined_check_results").fetchone()[0],
            2,
        )
        with self.assertRaises(OwnershipError):
            validator.validate()

    def test_timeout_and_unsupported_check_are_not_passes(self) -> None:
        validator = self.setup_graph()
        self.runner.status = CheckStatus.TIMED_OUT
        self.assertEqual(self.report(validator)["aggregate"]["state"], "failed")

    def test_report_write_failure_cannot_commit_aggregate_success(self) -> None:
        validator = self.setup_graph()
        validator.validate()
        with patch(
            "ai_orchestrator.orchestration.run_validation.write_private_json",
            side_effect=OSError("disk full"),
        ):
            with self.assertRaises(OSError):
                validator.publish()
        self.assertEqual(self.store.runs.get(validator.coordinator.run_id).state.value, "running")
        self.assertIsNone(self.db.connection.execute("SELECT * FROM run_reports").fetchone())
        validator.publish()
        self.assertEqual(self.runner.calls, 2)

    def test_unfinished_check_journal_requires_reconciliation(self) -> None:
        validator = self.setup_graph()
        self.runner.raise_error = True
        self.report(validator)
        from ai_orchestrator.orchestration.supervisor import Supervisor

        self.assertTrue(Supervisor(self.config, self.store).reconciliation_required)
        with self.assertRaises(OwnershipError):
            validator.validate()
        self.assertTrue(validator.coordinator.inspect()[2].cleanup_hold)
        with Database(self.config.state_dir, read_only=True) as db:
            self.assertEqual(
                db.connection.execute("SELECT state FROM run_validations").fetchone()[0],
                "interrupted",
            )

    def test_unsupported_isolation_records_unknown_without_fallback(self) -> None:
        from ai_orchestrator.orchestration.checks import MacReadOnlyChecks

        validator = self.setup_graph()
        validator.runner = MacReadOnlyChecks()
        with patch.object(MacReadOnlyChecks, "_verify", return_value=False):
            report = self.report(validator)
        self.assertEqual(report["aggregate"]["state"], "failed")
        checks = report["combined_checks"]
        self.assertTrue(
            all(c["evidence"]["reason"] == "check_isolation_unavailable" for c in checks)
        )

    def test_migration_rollback_preserves_v6_integration_and_task_evidence(self) -> None:
        import sqlite3
        from importlib.resources import files

        validator = self.setup_graph()
        before = self.record()["checkpoint"]
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE run_reports; DROP TABLE combined_check_results; "
            "DROP TABLE run_validations;"
            "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DELETE FROM schema_migrations WHERE version>=7; PRAGMA user_version=6;"
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
        )
        with Database(self.config.state_dir, read_only=True) as db:
            self.assertEqual(db.connection.execute("PRAGMA user_version").fetchone()[0], 6)
            self.assertEqual(
                db.connection.execute("SELECT checkpoint FROM integrations").fetchone()[0], before
            )
        resource = files("ai_orchestrator.storage").joinpath("migrations/007_run_validation.sql")
        with patch("ai_orchestrator.storage.database.files") as mocked:
            mocked.return_value.joinpath.return_value.read_text.return_value = (
                resource.read_text() + "\nINVALID SQL;\n"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 6)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='run_validations'"
            ).fetchone()
        )
        with Database(self.config.state_dir) as db:
            self.assertEqual(db.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
        self.assertTrue(all(t.accepted for t in validator.coordinator._tasks()))

    def test_cancellation_during_report_write_refreshes_snapshot_without_rechecking(self) -> None:
        from ai_orchestrator.orchestration.workspaces import write_private_json

        validator = self.setup_graph()
        validator.validate()
        writes = 0

        def raced(path: Path, value: object) -> None:
            nonlocal writes
            writes += 1
            if writes == 1:
                validator.coordinator.cancel(at=datetime.now(UTC))
            write_private_json(path, value)

        with patch("ai_orchestrator.orchestration.run_validation.write_private_json", raced):
            report = json.loads(validator.publish().read_text())
        self.assertEqual(report["aggregate"]["state"], "cancelled")
        self.assertEqual(self.runner.calls, 2)
        self.assertEqual(writes, 2)
