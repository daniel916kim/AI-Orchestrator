"""Lifecycle limit regressions with deterministic clocks and launch barriers."""

import subprocess
import sys
import threading
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

import test_integration
import test_run_validation

from ai_orchestrator.domain.events import (
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    Observation,
)
from ai_orchestrator.domain.models import CheckStatus, Usage
from ai_orchestrator.orchestration.checks import MacReadOnlyChecks, _run
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.orchestration.submission import CheckSpec
from ai_orchestrator.orchestration.workspaces import WorkspaceError, bounded_git
from ai_orchestrator.storage.accounting import elapsed_checkpoint, usage_summary
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.transport.pty import PtyConfig


class LaunchFenceTests(TestCase):
    def test_cancelled_live_git_is_reaped_but_helpers_remain_uncertain(self) -> None:
        cancel = threading.Event()
        launch = subprocess.Popen
        owned: list[subprocess.Popen[bytes]] = []

        def child(*args: Any, **kwargs: Any) -> subprocess.Popen[bytes]:
            process = launch(
                [sys.executable, "-c", "import time; time.sleep(30)"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
            )
            owned.append(process)
            cancel.set()
            return process

        with patch("ai_orchestrator.orchestration.workspaces.subprocess.Popen", side_effect=child):
            with self.assertRaises(WorkspaceError) as caught:
                bounded_git(Path("/"), ("status",), cancel=cancel)
        self.assertTrue(caught.exception.cleanup_uncertain)
        self.assertIsNotNone(owned[0].returncode)
        assert owned[0].stdout is not None
        self.assertTrue(owned[0].stdout.closed)

    def test_cancelled_checks_do_not_probe_or_allocate_a_transport(self) -> None:
        cancel = threading.Event()
        cancel.set()
        with patch("ai_orchestrator.orchestration.checks.PtyTransport") as transport:
            result = MacReadOnlyChecks().run(
                CheckSpec("check", ("tool",)), Path("/"), Path("/unused"), cancel, 10
            )
            self.assertEqual(result.result.status, CheckStatus.SKIPPED)
            self.assertTrue(result.cleanup_confirmed)
            evidence = _run(PtyConfig(Path("/tool"), (), Path("/"), Path("/unused")), cancel)
            self.assertTrue(evidence.cleanup)
            transport.assert_not_called()

    def test_expired_or_cancelled_git_never_launches(self) -> None:
        cancel = threading.Event()
        cancel.set()
        with patch("ai_orchestrator.orchestration.workspaces.subprocess.Popen") as launch:
            with self.assertRaises(WorkspaceError):
                bounded_git(Path("/"), ("status",), cancel=cancel)
            with self.assertRaises(WorkspaceError):
                bounded_git(Path("/"), ("status",), timeout=0)
            launch.assert_not_called()


class AccountingTests(test_integration.IntegrationFixture):
    def test_partial_usage_includes_every_attempt_and_keeps_unknowns(self) -> None:
        coordinator, dispatches = self.graph()
        for dispatch in dispatches:
            self.accept(coordinator, dispatch, {})
        first = self.store.attempts.get(dispatches[0].attempt_id)
        assert first.result is not None
        self.store.attempts.update(
            first,
            replace(first, result=replace(first.result, usage=Usage(10, 0))),
            at=datetime.now(UTC),
        )
        summary = usage_summary(self.store, coordinator.run_id)
        self.assertEqual(summary["source"], "client_reported")
        self.assertIsNone(summary["cost"])
        counters = summary["counters"]
        assert isinstance(counters, dict)
        self.assertEqual(
            counters["input_tokens"],
            {
                "known_total": 10,
                "known_attempts": 1,
                "missing_attempts": 1,
                "complete": False,
            },
        )
        self.assertEqual(counters["output_tokens"]["known_total"], 0)
        self.assertIsNone(counters["reasoning_output_tokens"]["known_total"])
        self.assertEqual(inspect_run(self.store, coordinator.run_id)["usage_summary"], summary)

    def test_restart_preserves_elapsed_checkpoint_with_unmeasured_gap(self) -> None:
        coordinator, dispatches = self.graph(1)
        self.accept(coordinator, dispatches[0], {})
        attempt = self.store.attempts.get(dispatches[0].attempt_id)
        event = self.store.events.append(
            Observation(
                EventScope.for_attempt(attempt.owner),
                ExecutionTimingObserved(12.5),
                datetime.now(UTC),
                EventSource.ENGINE,
            )
        )
        recovery = Reconciliation(self.store, str(uuid4()))
        Reconciliation(self.store, str(uuid4())).startup()
        checkpoint = elapsed_checkpoint(self.store, str(dispatches[0].attempt_id), owner_lost=True)
        self.assertEqual(checkpoint["last_confirmed_active_seconds"], 12.5)
        self.assertTrue(checkpoint["unmeasured_interval"])
        self.assertEqual(checkpoint["checkpoint_event_id"], event.id)
        # No cross-process monotonic subtraction or zero-filled interval.
        recovery.startup()
        self.assertEqual(
            checkpoint,
            elapsed_checkpoint(self.store, str(dispatches[0].attempt_id), owner_lost=True),
        )


class CombinedDeadlineTests(test_integration.IntegrationFixture):
    def setup_graph(self) -> RunValidator:
        coordinator, dispatches = self.graph(
            1, [{"name": name, "argv": ["tool"]} for name in ("first", "second")]
        )
        self.accept(coordinator, dispatches[0], {})
        self.integrate(coordinator)
        self.runner = test_run_validation.Runner()
        return RunValidator(coordinator, threading.Event(), self.runner)

    def test_setup_time_counts_against_combined_budget(self) -> None:
        validator = self.setup_graph()
        validator.deadline = 0
        validator.validate()
        self.assertEqual(self.runner.calls, 0)
        row = self.db.connection.execute("SELECT * FROM run_validations").fetchone()
        self.assertEqual(row["state"], "failed")
        self.assertEqual(row["reason"], "combined_validation_deadline")
        self.assertFalse(validator.coordinator.inspect()[2].cleanup_hold)

    def test_late_check_success_is_not_aggregate_success(self) -> None:
        validator = self.setup_graph()
        original = self.runner.run

        clock = [0.0]
        validator.deadline = 10

        def run(*args: Any, **kwargs: Any) -> object:
            result = original(*args, **kwargs)
            clock[0] = 11
            return result

        with (
            patch.object(self.runner, "run", side_effect=run),
            patch(
                "ai_orchestrator.orchestration.run_validation.time.monotonic",
                side_effect=lambda: clock[0],
            ),
        ):
            validator.validate()
        self.assertEqual(self.runner.calls, 1)
        row = self.db.connection.execute("SELECT * FROM run_validations").fetchone()
        self.assertEqual(row["reason"], "combined_validation_deadline")
        self.assertEqual(row["state"], "failed")
