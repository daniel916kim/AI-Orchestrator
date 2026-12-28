"""Retry decisions and crash boundaries use production reservations and storage."""

import sqlite3
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest import TestCase
from unittest.mock import patch
from uuid import uuid4

import test_submission
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import (
    CleanupObserved,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    Observation,
)
from ai_orchestrator.domain.models import AttemptResult, Failure
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    SubmissionState,
)
from ai_orchestrator.orchestration.coordinator import Coordinator, Dispatch, OwnershipError
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.orchestration.retry import StartupRetries, carried_seconds, retry_allowed
from ai_orchestrator.orchestration.submission import RunSpec, admit_submission, prepare_submission
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store


class RetryPolicyTests(TestCase):
    def test_only_proven_pre_submission_failure_with_cleanup_and_budget_is_eligible(self) -> None:
        good = Failure("startup_transient", "classified", False)
        arguments: dict[str, Any] = dict(
            cleanup_confirmed=True, consumed=False, active_seconds=1.0, budget=2.0
        )
        self.assertTrue(retry_allowed(SubmissionState.NOT_SUBMITTED, good, **arguments))
        for submission in (SubmissionState.UNKNOWN, SubmissionState.SUBMITTED):
            with self.subTest(submission=submission):
                self.assertFalse(retry_allowed(submission, good, **arguments))
        for failure in (
            None,
            replace(good, effects_uncertain=True),
            *(
                Failure(code, "not eligible", False)
                for code in (
                    "adapter_error",
                    "execution_error",
                    "preflight_rejected",
                    "cancelled",
                    "startup_deadline",
                    "active_deadline",
                    "execution_incomplete",
                    "check_failed",
                )
            ),
        ):
            with self.subTest(failure=failure):
                self.assertFalse(retry_allowed(SubmissionState.NOT_SUBMITTED, failure, **arguments))
        for changes in (
            {"cleanup_confirmed": False},
            {"consumed": True},
            {"active_seconds": None},
            {"active_seconds": 2.0},
            {"active_seconds": -1.0},
        ):
            with self.subTest(changes=changes):
                self.assertFalse(
                    retry_allowed(SubmissionState.NOT_SUBMITTED, good, **(arguments | changes))
                )


class RetryStorageTests(TestCase):
    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    setUp = test_submission.SubmissionTests.setUp

    def failed(self) -> tuple[Coordinator, Dispatch, StartupRetries]:
        mapping = {
            "schema_version": 2,
            "goal": "Retry fixture",
            "repository": str(self.repo),
            "base_revision": "HEAD",
            "client_profile": "codex",
            "requirements": {"forced_cleanup": False},
            "tasks": [{"key": "one", "brief": "fixture", "artifact_paths": ["result.txt"]}],
        }
        spec = RunSpec.from_mapping(mapping, base_dir=self.root)
        run = admit_submission(spec, self.config, self.store, request_id=uuid4())
        at = datetime.now(UTC)
        c = Coordinator(self.store, run.run.id, uuid4())
        c.initialize(at=at)
        (d,) = c.reserve_ready(at=at)
        with patch("ai_orchestrator.orchestration.submission.validate_profile"):
            prepared = prepare_submission(
                spec.tasks[0].execution, self.config, self.store, dispatch=d
            )
        c.prepared(d.id, at=at)
        starting = prepared.attempt.transition(AttemptState.STARTING)
        self.store.attempts.update(prepared.attempt, starting, at=at)
        result = AttemptResult(
            starting.owner,
            SubmissionState.NOT_SUBMITTED,
            CompletionState.NOT_OBSERVED,
            ProcessState.LOST,
            failure=Failure("startup_transient", "classified", False),
        )
        self.store.attempts.update(
            starting, replace(starting.transition(AttemptState.FAILED), result=result), at=at
        )
        for payload in (
            ExecutionTimingObserved(1.25, stopped=True),
            CleanupObserved(True, True, True),
        ):
            self.store.events.append(
                Observation(
                    EventScope.for_attempt(starting.owner, prepared.session.id),
                    payload,
                    at,
                    EventSource.ENGINE,
                )
            )
        c.finish(d.id, cleanup_confirmed=True, at=at)
        return c, d, StartupRetries(c)

    def test_authorization_and_consumption_are_single_use_and_reject_stale_callbacks(self) -> None:
        c, d, retries = self.failed()
        at = datetime.now(UTC)
        self.assertTrue(retries.authorize(d, budget=10, at=at))
        self.assertFalse(retries.authorize(d, budget=10, at=at))
        replacement = retries.consume(d.task_id, at=at)
        assert replacement is not None
        self.assertNotEqual(replacement.attempt_id, d.attempt_id)
        self.assertEqual(carried_seconds(self.store, replacement.attempt_id), 1.25)
        self.assertIsNone(retries.consume(d.task_id, at=at))
        with self.assertRaises(ValueError):
            c.prepared(d.id, at=at)
        self.assertEqual(len(c._tasks()), 1)
        self.assertEqual(c._tasks()[0].task.id, d.task_id)
        with self.assertRaises(OwnershipError):
            StartupRetries(Coordinator(self.store, c.run_id, uuid4())).consume(d.task_id, at=at)

    def test_restart_abandons_authorized_retry_without_preparing_or_launching(self) -> None:
        c, d, retries = self.failed()
        self.assertTrue(retries.authorize(d, budget=10, at=datetime.now(UTC)))
        with patch("subprocess.Popen", side_effect=AssertionError("restart must not launch")):
            Reconciliation(self.store, str(uuid4())).startup()
            Reconciliation(self.store, str(uuid4())).startup()
        row = self.db.connection.execute("SELECT * FROM startup_retries").fetchone()
        self.assertEqual(row["state"], "abandoned")
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM dispatch_reservations").fetchone()[0],
            1,
        )
        with self.assertRaises(OwnershipError):
            retries.consume(d.task_id, at=datetime.now(UTC))

    def test_crash_after_consumption_never_replays_saved_reservation(self) -> None:
        c, d, retries = self.failed()
        self.assertTrue(retries.authorize(d, budget=10, at=datetime.now(UTC)))
        replacement = retries.consume(d.task_id, at=datetime.now(UTC))
        assert replacement is not None
        Reconciliation(self.store, str(uuid4())).startup()
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM startup_retries").fetchone()[0],
            "consumed",
        )
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )
        with self.assertRaises(OwnershipError):
            c.prepared(replacement.id, at=datetime.now(UTC))
        self.assertEqual(carried_seconds(self.store, replacement.attempt_id), 1.25)

    def test_schema_eleven_migration_preserves_dispatch_and_work_bindings(self) -> None:
        c, d, _ = self.failed()
        before = [
            tuple(r) for r in self.db.connection.execute("SELECT * FROM dispatch_reservations")
        ]
        self.db.close()
        path = self.db.path
        with sqlite3.connect(path) as connection:
            connection.executescript(PLANNING_DOWNGRADE)
            connection.execute("DROP TABLE data_cleanup")
            connection.execute("DROP TABLE startup_retries")
            connection.execute("DELETE FROM schema_migrations WHERE version>=12")
            connection.execute("PRAGMA user_version=11")
        self.db = Database(self.config.state_dir)
        self.addCleanup(self.db.close)
        self.store = Store(self.db)
        self.assertEqual(
            before,
            [tuple(r) for r in self.db.connection.execute("SELECT * FROM dispatch_reservations")],
        )
        self.assertIsNone(self.db.connection.execute("PRAGMA foreign_key_check").fetchone())
        self.assertEqual(
            Coordinator(self.store, c.run_id, c.owner_id)._tasks()[0].task.id, d.task_id
        )
