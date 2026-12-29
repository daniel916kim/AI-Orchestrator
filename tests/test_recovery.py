"""Startup crash windows and inventory use production storage, without clients."""

import json
import sqlite3
import threading
from dataclasses import replace
from unittest.mock import patch
from uuid import uuid4

import test_integration
import test_storage
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.domain.events import CleanupObserved, EventScope, EventSource, Observation
from ai_orchestrator.domain.recovery import RecoveryOutcome
from ai_orchestrator.domain.states import AttemptState, SubmissionState
from ai_orchestrator.orchestration.backend import BackendBusy, PtyExecutionBackend
from ai_orchestrator.orchestration.coordinator import OwnershipError
from ai_orchestrator.orchestration.integration import Integration
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.orchestration.workspaces import write_private_json
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.recovery import RecoveryRepository
from ai_orchestrator.storage.repositories import Store


class RecoveryTests(test_storage.StorageFixture):
    def restart(self) -> Reconciliation:
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        return recovery

    def test_restart_preserves_originals_and_orders_idempotent_decisions(self) -> None:
        running = self.running()
        original = self.db.connection.execute("SELECT payload FROM attempts").fetchone()[0]
        recovery = self.restart()
        records = self.db.connection.execute(
            "SELECT * FROM recovery_records ORDER BY id"
        ).fetchall()
        events = self.db.connection.execute("SELECT * FROM recovery_events ORDER BY id").fetchall()
        self.assertTrue(recovery.records.has_holds())
        attempt = next(row for row in records if row["resource_kind"] == "attempts")
        self.assertEqual(attempt["outcome"], "interrupted")
        self.assertEqual(attempt["submission"], "submitted")
        self.assertEqual(attempt["attempt_id"], str(running.owner.attempt_id))
        self.restart()
        self.assertEqual(
            records,
            self.db.connection.execute("SELECT * FROM recovery_records ORDER BY id").fetchall(),
        )
        self.assertEqual(
            events,
            self.db.connection.execute("SELECT * FROM recovery_events ORDER BY id").fetchall(),
        )
        self.assertEqual(
            original, self.db.connection.execute("SELECT payload FROM attempts").fetchone()[0]
        )
        for row in records:
            ordered = self.db.connection.execute(
                "SELECT kind,revision FROM recovery_events WHERE recovery_id=? ORDER BY id",
                (row["id"],),
            ).fetchall()
            self.assertEqual([tuple(item) for item in ordered], [("intent", 0), ("decision", 1)])

    def test_second_crash_after_intent_and_after_decision_converges(self) -> None:
        self.running()
        original = RecoveryRepository.decide
        for boundary in ("before", "after"):

            def crash(
                repository: RecoveryRepository,
                *args: object,
                boundary: str = boundary,
                **kwargs: object,
            ) -> None:
                if boundary == "after":
                    original(repository, *args, **kwargs)  # type: ignore[arg-type]
                raise RuntimeError("injected crash")

            with patch.object(RecoveryRepository, "decide", crash):
                with self.assertRaisesRegex(RuntimeError, "injected crash"):
                    self.restart()
        recovery = self.restart()
        self.assertFalse(recovery.records.pending())
        self.assertTrue(recovery.records.has_holds())
        self.assertFalse(self.db.connection.in_transaction)
        self.assertEqual(
            self.db.connection.execute(
                "SELECT count(*) FROM supervisor_instances WHERE inventory_completed_at IS NULL"
            ).fetchone()[0],
            2,
        )

    def test_terminal_attempt_without_cleanup_remains_held(self) -> None:
        running = self.running()
        failed = running.transition(AttemptState.FAILED)
        self.store.attempts.update(running, failed, at=test_storage.NOW)
        self.restart()
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='attempts'"
        ).fetchone()
        self.assertEqual(row["cleanup"], "unresolved")
        self.assertTrue(row["hold"])
        self.assertEqual(self.store.attempts.get(self.ref.attempt_id).state, AttemptState.FAILED)

    def test_confirmed_terminal_evidence_is_preserved(self) -> None:
        running = self.running()
        self.store.attempts.update(
            running, running.transition(AttemptState.FAILED), at=test_storage.NOW
        )
        self.store.events.append(
            Observation(
                EventScope.for_attempt(self.ref, self.session.id),
                CleanupObserved(True, True, True),
                test_storage.NOW,
                EventSource.ENGINE,
            )
        )
        self.restart()
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='attempts'"
        ).fetchone()
        self.assertEqual(row["outcome"], "preserved")
        self.assertFalse(row["hold"])
        self.assertFalse(
            self.db.connection.execute(
                "SELECT 1 FROM recovery_records WHERE resource_kind='workspaces'"
            ).fetchone()
        )

    def test_orphan_partial_workspace_and_nested_scopes_are_inventoried(self) -> None:
        attempt = self.db.paths.directory(f"runs/{uuid4()}/attempts/{uuid4()}")
        scope = self.db.paths.directory(f"containers/{uuid4()}/probe")
        write_private_json(scope / "scope.json", {"version": 1, "state": "creating"})
        with patch("subprocess.Popen", side_effect=AssertionError("startup must not execute")):
            self.restart()
        resources = {
            row[0]: row[1]
            for row in self.db.connection.execute(
                "SELECT resource_id,outcome FROM recovery_records"
            )
        }
        self.assertEqual(resources[str(attempt.relative_to(self.db.state_dir))], "interrupted")
        self.assertEqual(
            resources[str((scope / "scope.json").relative_to(self.db.state_dir))], "unresolved"
        )

    def test_malformed_and_symlinked_journals_keep_holds_without_following(self) -> None:
        scope = self.db.paths.directory("containers/orphan")
        target = self.root / "foreign"
        target.write_text('{"state":"removed"}')
        (scope / "scope.json").symlink_to(target)
        self.restart()
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='container_journal'"
        ).fetchone()
        self.assertEqual(row["phase"], "unreadable_or_malformed")
        self.assertTrue(row["hold"])
        self.assertNotIn("sha256", json.loads(row["evidence"]))
        self.assertTrue((scope / "scope.json").is_symlink())

    def test_migration_from_phase_four_preserves_payloads_and_has_no_external_io(self) -> None:
        path = self.db.path
        self.db.close()
        connection = sqlite3.connect(path)
        connection.executescript(PLANNING_DOWNGRADE)
        for table in (
            "startup_retries",
            "data_cleanup",
            "recovery_events",
            "recovery_records",
            "supervisor_instances",
        ):
            connection.execute(f"DROP TABLE {table}")
        connection.execute("DELETE FROM schema_migrations WHERE version>=10")
        connection.execute("PRAGMA user_version=9")
        previous = connection.execute("SELECT payload FROM attempts").fetchone()[0]
        connection.commit()
        connection.close()
        with patch("subprocess.Popen", side_effect=AssertionError("migration must not execute")):
            self.db = Database(self.root / "state")
        self.addCleanup(self.db.close)
        self.store = Store(self.db)
        self.assertEqual(
            previous, self.db.connection.execute("SELECT payload FROM attempts").fetchone()[0]
        )
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM recovery_records").fetchone()[0], 0
        )

    def test_saved_resolution_is_returned_without_a_second_mutation(self) -> None:
        recovery = self.restart()
        row = self.db.connection.execute("SELECT id FROM recovery_records LIMIT 1").fetchone()
        record = recovery.records.get(row[0])
        result = recovery.records.decide(
            replace(record, revision=0, outcome=None),
            RecoveryOutcome.PRESERVED,
            reason="must_not_replace_evidence",
            hold=False,
            supervisor_id=recovery.supervisor_id,
            at=test_storage.NOW.isoformat(),
        )
        self.assertEqual(result, record)

    def test_launch_fence_and_offline_bounded_inspection(self) -> None:
        self.restart()
        with self.assertRaises(BackendBusy):
            PtyExecutionBackend(self.store).require_capacity()
        with Database(self.db.state_dir, read_only=True) as database:
            snapshot = inspect_run(Store(database), self.run_record.id)
            self.assertIn("recovery", snapshot)
            page = RecoveryRepository(database).inspect()
            self.assertLessEqual(len(json.dumps(page).encode()), 130 * 1024)
        self.assertEqual(
            self.store.attempts.get(self.ref.attempt_id).submission, SubmissionState.NOT_SUBMITTED
        )

    def test_lost_wait_requests_delivery_and_validation_are_inventoried(self) -> None:
        from ai_orchestrator.domain.events import ValidationStarted

        self.running()
        request = self.input_request()
        self.store.inputs.open(request)
        owner = uuid4()
        self.store.inputs.claim(request.id, owner, at=test_storage.NOW)
        self.db.connection.execute(
            "INSERT INTO inspection_requests VALUES "
            "(?,?,?,?,?,'unknown',0,'pending',?,NULL,NULL,NULL)",
            (
                str(uuid4()),
                str(self.ref.run_id),
                str(self.ref.task_id),
                str(self.ref.attempt_id),
                str(self.session.id),
                str(owner),
            ),
        )
        self.db.connection.execute(
            "INSERT INTO input_deliveries VALUES (?,?,?,'started')",
            (str(request.id), str(self.session.id), str(owner)),
        )
        self.store.events.append(
            Observation(
                EventScope.for_attempt(self.ref, self.session.id),
                ValidationStarted(uuid4(), "validation/report.json"),
                test_storage.NOW,
                EventSource.ENGINE,
            )
        )
        self.restart()
        kinds = {
            row[0]: row[1]
            for row in self.db.connection.execute(
                "SELECT resource_kind,outcome FROM recovery_records"
            )
        }
        for kind in ("input_requests", "inspection_requests", "input_deliveries", "validation"):
            self.assertEqual(kinds[kind], "interrupted")
        # Step 1 retains history; actionable request restoration is step 3.
        self.assertEqual(self.store.inputs.get(request.id).input_owner_id, owner)
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM input_deliveries").fetchone()[0],
            "started",
        )

    def test_workspace_parent_symlinks_are_not_followed(self) -> None:
        run_root = self.db.paths.directory("runs")
        foreign = self.root / "foreign"
        foreign.mkdir(mode=0o700)
        (foreign / "attempts").mkdir(mode=0o700)
        (run_root / "foreign-run").symlink_to(foreign, target_is_directory=True)
        with patch.object(Reconciliation, "_journal", side_effect=AssertionError("foreign read")):
            self.restart()
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_id='runs/foreign-run'"
        ).fetchone()
        self.assertEqual(row["outcome"], "unresolved")
        self.assertTrue(row["hold"])

    def test_recovery_migration_failure_rolls_back_all_new_tables(self) -> None:
        from importlib.resources import files

        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; DROP TABLE data_cleanup;"
            "DELETE FROM schema_migrations WHERE version>=10; PRAGMA user_version=9;"
        )
        migration = (
            files("ai_orchestrator.storage").joinpath("migrations/010_recovery.sql").read_text()
        )
        with patch("ai_orchestrator.storage.database.files") as resource:
            resource.return_value.joinpath.return_value.read_text.return_value = (
                migration + "BAD SQL;"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.db.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 9)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT name FROM sqlite_master WHERE name='recovery_records'"
            ).fetchone()
        )
        self.assertEqual(self.store.attempts.get(self.ref.attempt_id), self.attempt)
        with Database(self.db.state_dir) as database:
            self.assertEqual(database.connection.execute("PRAGMA foreign_key_check").fetchall(), [])


class CoordinatorRecoveryTests(test_integration.IntegrationFixture):
    def test_inventory_dispatch_work_integration_checks_and_unfinished_admission(self) -> None:
        coordinator, dispatches = self.graph()
        run_id = str(coordinator.run_id)
        self.db.connection.execute(
            "INSERT INTO integrations VALUES (?,1,?,'branch',?,?,'running',0,NULL)",
            (run_id, str(self.root / "integration"), self.commit, self.commit),
        )
        self.db.connection.execute(
            "INSERT INTO run_validations VALUES (?,1,?,NULL,'digest','running',NULL)",
            (run_id, self.commit),
        )
        self.db.connection.execute(
            "INSERT INTO combined_check_results VALUES (?,0,'{}',?)",
            (run_id, json.dumps({"reason": "check_running", "cleanup_confirmed": False})),
        )
        identity = str(uuid4())
        self.db.connection.execute(
            "INSERT INTO start_requests(id,digest) VALUES (?,'digest')", (identity,)
        )
        recovery = Reconciliation(self.store, str(uuid4()))
        self.assertTrue(recovery.startup())
        kinds = {
            row[0]
            for row in self.db.connection.execute("SELECT resource_kind FROM recovery_records")
        }
        self.assertTrue(
            {
                "runs",
                "tasks",
                "start_requests",
                "dispatch_reservations",
                "coordinator_work",
                "coordinators",
                "integrations",
                "run_validations",
                "combined_check_results",
            }
            <= kinds
        )
        for operation in (
            lambda: coordinator.reserve_ready(at=test_storage.NOW),
            lambda: coordinator.reserve_work("git", at=test_storage.NOW),
            lambda: Integration(coordinator, threading.Event()).run(),
            lambda: RunValidator(coordinator, threading.Event()).validate(),
        ):
            with self.assertRaises((OwnershipError, ValueError)):
                operation()
        self.assertEqual(
            len(dispatches),
            self.db.connection.execute("SELECT count(*) FROM dispatch_reservations").fetchone()[0],
        )
