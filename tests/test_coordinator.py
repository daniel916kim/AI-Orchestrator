"""Production coordinator reservations, races, and cleanup fences; no AI processes."""

import sqlite3
import threading
import unittest
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import test_submission
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import CleanupObserved, EventScope, EventSource, Observation
from ai_orchestrator.domain.models import (
    Artifact,
    Attempt,
    AttemptRef,
    AttemptResult,
    Session,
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
from ai_orchestrator.orchestration.coordinator import Coordinator, OwnershipError
from ai_orchestrator.orchestration.submission import RunSpec, TaskSpec, admit_submission
from ai_orchestrator.storage.database import SCHEMA_VERSION, Database
from ai_orchestrator.storage.repositories import Store


class CoordinatorTests(unittest.TestCase):
    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    spec: TaskSpec
    commit: str
    setUp = test_submission.SubmissionTests.setUp

    def mapping(self) -> dict[str, Any]:
        return {
            "schema_version": 2,
            "goal": "Dependency readiness",
            "repository": str(self.repo),
            "base_revision": "HEAD",
            "client_profile": "codex",
            "requirements": {"forced_cleanup": False},
            "tasks": [
                {
                    "key": "consumer",
                    "brief": "Read input",
                    "artifact_paths": ["result.txt"],
                    "dependencies": ["producer"],
                    "artifact_inputs": [
                        {
                            "dependency": "producer",
                            "artifact": "data.txt",
                            "input_path": ".ai-orchestrator-inputs/data.txt",
                        }
                    ],
                },
                {"key": "producer", "brief": "Write data", "artifact_paths": ["data.txt"]},
            ],
        }

    def coordinator(self, *, sessions: int = 2, preparation: int = 2) -> Coordinator:
        mapping = self.mapping()
        mapping["limits"] = {"max_sessions": sessions}
        mapping["tasks"].append(
            {"key": "independent", "brief": "Write other.txt", "artifact_paths": ["other.txt"]}
        )
        admitted = admit_submission(
            RunSpec.from_mapping(mapping, base_dir=self.root),
            self.config,
            self.store,
            request_id=uuid4(),
        )
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=self.now(), preparation_limit=preparation)
        return coordinator

    def now(self) -> datetime:
        return datetime.now(UTC)

    def test_reservations_commit_once_before_preparation(self) -> None:
        coordinator = self.coordinator()
        dispatches = coordinator.reserve_ready(at=self.now())
        self.assertEqual(len(dispatches), 2)
        self.assertEqual(len({d.attempt_id for d in dispatches}), 2)
        self.assertEqual(len({d.workspace_id for d in dispatches}), 2)
        self.assertEqual(len({d.session_id for d in dispatches}), 2)
        with Database(self.config.state_dir, read_only=True) as db:
            self.assertEqual(
                db.connection.execute("SELECT count(*) FROM dispatch_reservations").fetchone()[0], 2
            )
            for dispatch in dispatches:
                self.assertEqual(Store(db).tasks.get(dispatch.task_id).state, TaskState.RUNNING)
            self.assertIn(
                "dispatch_reserved",
                [
                    e.payload.code
                    for e in Store(db).events.list(coordinator.run_id)
                    if hasattr(e.payload, "code")
                ],
            )
        for table in ("attempts", "workspaces", "sessions"):
            self.assertEqual(
                self.db.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
            )
        self.assertFalse((self.config.state_dir / "runs").exists())
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 2)
        self.assertFalse(self.db.connection.in_transaction)

    def test_wait_cancel_and_uncertain_cleanup_retain_slots(self) -> None:
        coordinator = self.coordinator(sessions=1)
        (dispatch,) = coordinator.reserve_ready(at=self.now())
        coordinator.prepared(dispatch.id, at=self.now())
        coordinator.observe_session(dispatch.id, "waiting", at=self.now())
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 1)
        owned = coordinator.cancel(at=self.now())
        self.assertEqual([d.id for d in owned], [dispatch.id])
        self.assertEqual(coordinator.inspect()[1].phase, "cancelling")
        with self.assertRaises(ValueError):
            coordinator.observe_session(dispatch.id, "running", at=self.now())
        coordinator.finish(dispatch.id, cleanup_confirmed=False, at=self.now())
        self.assertTrue(coordinator.inspect()[2].cleanup_hold)
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 1)
        coordinator.finish(dispatch.id, cleanup_confirmed=True, at=self.now())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 0)
        self.assertEqual(coordinator.inspect()[1].state, RunState.CANCELLED)
        events = len(self.store.events.list(coordinator.run_id))
        coordinator.finish(dispatch.id, cleanup_confirmed=True, at=self.now())
        self.assertEqual(len(self.store.events.list(coordinator.run_id)), events)
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())

    def test_preparation_failure_blocks_descendant_but_independent_can_finish(self) -> None:
        coordinator = self.coordinator(sessions=1)
        (dispatch,) = coordinator.reserve_ready(at=self.now())
        coordinator.finish(
            dispatch.id,
            failure="failed",
            reason="workspace_creation_failed",
            cleanup_confirmed=False,
            at=self.now(),
        )
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 1)
        self.assertTrue(coordinator.inspect()[2].cleanup_hold)
        self.assertIn(
            "workspace_creation_failed",
            [
                e.payload.message
                for e in self.store.events.list(coordinator.run_id)
                if hasattr(e.payload, "message")
            ],
        )
        coordinator.finish(dispatch.id, cleanup_confirmed=True, at=self.now())
        (independent,) = coordinator.reserve_ready(at=self.now())
        self.assertNotEqual(independent.task_id, dispatch.task_id)
        states = [t.task.state for t in coordinator._tasks()]
        self.assertIn(TaskState.BLOCKED, states)
        coordinator.finish(independent.id, failure="failed", cleanup_confirmed=True, at=self.now())
        self.assertEqual(coordinator.inspect()[1].state, RunState.FAILED)

    def test_separate_preparation_validation_and_git_bounds(self) -> None:
        coordinator = self.coordinator(preparation=1)
        (first,) = coordinator.reserve_ready(at=self.now())
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        coordinator.prepared(first.id, at=self.now())
        (second,) = coordinator.reserve_ready(at=self.now())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 2)
        validation = coordinator.reserve_work("validation", dispatch_id=first.id, at=self.now())
        git = coordinator.reserve_work("git", dispatch_id=second.id, at=self.now())
        assert validation is not None and git is not None
        self.assertIsNone(coordinator.reserve_work("validation", at=self.now()))
        self.assertIsNone(coordinator.reserve_work("git", at=self.now()))
        coordinator.finish_work(validation, cleanup_confirmed=True, at=self.now())
        self.assertIsNone(
            coordinator.reserve_work("validation", dispatch_id=first.id, at=self.now())
        )
        self.assertIsNotNone(
            coordinator.reserve_work("validation", dispatch_id=second.id, at=self.now())
        )
        coordinator.finish_work(git, cleanup_confirmed=False, at=self.now())
        self.assertTrue(coordinator.inspect()[2].cleanup_hold)
        self.assertIsNone(coordinator.reserve_work("git", at=self.now()))
        coordinator.finish_work(git, cleanup_confirmed=True, at=self.now())
        self.assertFalse(coordinator.inspect()[2].cleanup_hold)

    def test_gates_and_cancellation_prevent_late_preparation(self) -> None:
        coordinator = self.coordinator()
        root = coordinator._tasks()[0]
        coordinator.set_gates(
            root.task.id, handoffs_ready=True, clarification_resolved=False, at=self.now()
        )
        dispatches = coordinator.reserve_ready(at=self.now())
        self.assertEqual(len(dispatches), 1)
        self.assertNotEqual(dispatches[0].task_id, root.task.id)
        coordinator.set_gates(
            root.task.id, handoffs_ready=True, clarification_resolved=True, at=self.now()
        )
        (first,) = coordinator.reserve_ready(at=self.now())
        coordinator.cancel(at=self.now())
        with self.assertRaises(ValueError):
            coordinator.prepared(first.id, at=self.now())
        with self.assertRaises(ValueError):
            coordinator.reserve_work("git", at=self.now())
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())

    def test_replacement_ownership_refused_and_saved_launch_not_replayed(self) -> None:
        coordinator = self.coordinator()
        coordinator.reserve_ready(at=self.now())
        with Database(self.config.state_dir) as db:
            replacement = Coordinator(Store(db), coordinator.run_id, uuid4())
            with self.assertRaises(OwnershipError):
                replacement.initialize(at=self.now())
            with self.assertRaises(OwnershipError):
                replacement.reserve_ready(at=self.now())
            self.assertEqual(replacement.inspect()[2].occupied_sessions, 2)
            original = Coordinator(Store(db), coordinator.run_id, coordinator.owner_id)
            original.initialize(at=self.now())
            self.assertEqual(original.reserve_ready(at=self.now()), ())

    def test_atomic_rollback_and_outer_transaction_rejection(self) -> None:
        coordinator = self.coordinator()
        before = self.store.events.list(coordinator.run_id)
        with patch.object(coordinator, "_event", side_effect=RuntimeError("event failed")):
            with self.assertRaises(RuntimeError):
                coordinator.reserve_ready(at=self.now())
        self.assertEqual(self.store.events.list(coordinator.run_id), before)
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 0)
        self.assertTrue(all(t.task.state is TaskState.PENDING for t in coordinator._tasks()))
        with self.db.transaction():
            with self.assertRaises(ValueError):
                coordinator.reserve_ready(at=self.now())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 0)

    def test_competing_callbacks_reserve_only_once(self) -> None:
        coordinator = self.coordinator()
        barrier = threading.Barrier(2)
        results: list[int] = []
        errors: list[BaseException] = []

        def reserve() -> None:
            try:
                with Database(self.config.state_dir) as db:
                    worker = Coordinator(Store(db), coordinator.run_id, coordinator.owner_id)
                    barrier.wait(timeout=5)
                    results.append(len(worker.reserve_ready(at=self.now())))
            except BaseException as error:
                errors.append(error)

        workers = [threading.Thread(target=reserve) for _ in range(2)]
        for worker in workers:
            worker.start()
        for worker in workers:
            worker.join(timeout=10)
            self.assertFalse(worker.is_alive())
        self.assertEqual(errors, [])
        self.assertEqual(sorted(results), [0, 2])
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 2)
        dispatch_id = self.db.connection.execute(
            "SELECT id FROM dispatch_reservations LIMIT 1"
        ).fetchone()[0]
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.connection.execute(
                "INSERT INTO dispatch_reservations SELECT 'other',payload_version,task_id,run_id,"
                "attempt_id,workspace_id,session_id,state,cleanup_uncertain,outcome,reason "
                "FROM dispatch_reservations WHERE id=?",
                (dispatch_id,),
            )

    def test_forward_migration_preserves_admitted_graph_and_rolls_back_failure(self) -> None:
        coordinator = self.coordinator()
        tasks = coordinator._tasks()
        # Restore the exact schema-3 boundary with a real accepted graph.
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE run_reports; DROP TABLE combined_check_results; "
            "DROP TABLE run_validations; "
            "DROP TABLE integration_steps; DROP TABLE integrations; DROP TABLE change_bundles; "
            "DROP TABLE handoff_deliveries; DROP TABLE handoff_snapshots; "
            "DROP TABLE handoff_failures; DROP TABLE coordinator_requests; "
            "DROP TABLE coordinator_work; DROP TABLE dispatch_reservations; "
            "DROP TABLE task_gates; DROP TABLE coordinators; "
            "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DELETE FROM schema_migrations WHERE version>=4; PRAGMA user_version=3;"
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
        )
        with Database(self.config.state_dir, read_only=True) as database:
            self.assertEqual(Store(database).runs.get(coordinator.run_id).state, RunState.PENDING)
            self.assertEqual(database.connection.execute("PRAGMA user_version").fetchone()[0], 3)
        resource = files("ai_orchestrator.storage").joinpath("migrations/004_dispatch_policy.sql")
        with patch("ai_orchestrator.storage.database.files") as mocked:
            mocked.return_value.joinpath.return_value.read_text.return_value = (
                resource.read_text() + "\nINVALID SQL;\n"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 3)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT name FROM sqlite_master WHERE name='coordinators'"
            ).fetchone()
        )
        with Database(self.config.state_dir) as database:
            self.assertEqual(
                database.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertEqual(database.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            store = Store(database)
            self.assertEqual(
                tuple(store.tasks.get(t.task.id) for t in tasks), tuple(t.task for t in tasks)
            )

    def test_ownership_loss_holds_every_launch(self) -> None:
        coordinator = self.coordinator(sessions=1)
        coordinator.reserve_ready(at=self.now())
        coordinator.lose_ownership(at=self.now())
        plan, outcome, capacity = coordinator.inspect()
        self.assertTrue(capacity.cleanup_hold)
        self.assertEqual(plan.dispatch, ())
        self.assertEqual(outcome.phase, "ownership_unresolved")
        self.assertIn("ownership_interrupted", outcome.reasons)
        with self.assertRaises(OwnershipError):
            coordinator.reserve_ready(at=self.now())

    def test_dependency_needs_durable_acceptance_cleanup_and_handoff(self) -> None:
        coordinator = self.coordinator()
        producer, independent = coordinator.reserve_ready(at=self.now())
        coordinator.prepared(producer.id, at=self.now())
        task = self.store.tasks.get(producer.task_id)
        owner = AttemptRef(coordinator.run_id, task.id, producer.attempt_id)
        workspace = Workspace(
            producer.workspace_id, owner, self.db.paths.directory("fixture-workspace")
        )
        attempt = Attempt(
            owner,
            self.config.select_client("codex", needs_write=True).id,
            workspace.id,
            task.criteria,
        )
        session = Session(producer.session_id, owner)
        self.store.attempts.create(attempt, workspace, session, at=self.now())
        for state in (AttemptState.STARTING, AttemptState.RUNNING):
            current = attempt.transition(state)
            self.store.attempts.update(attempt, current, at=self.now())
            attempt = current
        starting = session.transition(ProcessState.STARTING)
        self.store.sessions.update(session, starting, at=self.now())
        exited = starting.transition(ProcessState.EXITED, exit_code=0)
        self.store.sessions.update(starting, exited, at=self.now())
        (workspace.path / "data.txt").write_text("verified data")
        artifact = Artifact(uuid4(), owner, "data.txt", True)
        self.store.artifacts.add(artifact, at=self.now())
        # Process exit and early verified output cannot release dependencies.
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        accepted = attempt.accept_result(
            AttemptResult(
                owner,
                SubmissionState.SUBMITTED,
                CompletionState.CONFIRMED,
                ProcessState.EXITED,
                0,
                artifacts=(artifact,),
            )
        )
        self.store.attempts.update(attempt, accepted, at=self.now())
        self.store.tasks.accept(task, accepted.owner.attempt_id, at=self.now())
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        self.store.events.append(
            Observation(
                EventScope.for_attempt(owner, session.id),
                CleanupObserved(True, True, True),
                self.now(),
                EventSource.ENGINE,
            )
        )
        coordinator.finish(producer.id, cleanup_confirmed=True, at=self.now())
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())  # No handoff snapshot yet.
        consumer = coordinator._tasks()[1]
        coordinator.set_gates(
            consumer.task.id, handoffs_ready=True, clarification_resolved=True, at=self.now()
        )
        # Preserve the old global cleanup hold even with an apparently free slot.
        self.store.events.append(
            Observation(
                EventScope.for_attempt(owner, session.id),
                CleanupObserved(True, True, False),
                self.now(),
                EventSource.ENGINE,
            )
        )
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())
        self.assertTrue(coordinator.inspect()[2].cleanup_hold)
        self.store.events.append(
            Observation(
                EventScope.for_attempt(owner, session.id),
                CleanupObserved(True, True, True),
                self.now(),
                EventSource.ENGINE,
            )
        )
        (dispatched,) = coordinator.reserve_ready(at=self.now())
        self.assertEqual(dispatched.task_id, consumer.task.id)
        self.assertNotEqual(dispatched.task_id, independent.task_id)
        self.assertEqual(coordinator.reserve_ready(at=self.now()), ())

    def test_cancel_after_session_release_fences_pending_validation(self) -> None:
        coordinator = self.coordinator(sessions=1)
        (dispatched,) = coordinator.reserve_ready(at=self.now())
        coordinator.prepared(dispatched.id, at=self.now())
        coordinator.finish(dispatched.id, cleanup_confirmed=True, at=self.now())
        self.assertEqual(coordinator.inspect()[1].state, RunState.RUNNING)
        self.assertEqual(coordinator.cancel(at=self.now()), ())
        self.assertEqual(coordinator.inspect()[1].state, RunState.CANCELLED)
        self.assertEqual(self.store.tasks.get(dispatched.task_id).state, TaskState.CANCELLED)

    def test_cleanup_hold_fences_already_reserved_preparation(self) -> None:
        coordinator = self.coordinator()
        first, second = coordinator.reserve_ready(at=self.now())
        coordinator.finish(first.id, cleanup_confirmed=False, failure="failed", at=self.now())
        with self.assertRaises(OwnershipError):
            coordinator.prepared(second.id, at=self.now())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 2)
        coordinator.finish(first.id, cleanup_confirmed=True, at=self.now())
        coordinator.prepared(second.id, at=self.now())
        self.assertEqual(coordinator.inspect()[2].occupied_sessions, 1)

    def test_cancel_preserves_a_terminal_run(self) -> None:
        coordinator = self.coordinator()
        coordinator.reserve_ready(at=self.now())
        coordinator.cancel(at=self.now())
        for dispatch in coordinator.cancel(at=self.now()):
            coordinator.finish(dispatch.id, cleanup_confirmed=True, at=self.now())
        run = self.store.runs.get(coordinator.run_id)
        self.store.runs.transition(run, RunState.CANCELLED, at=self.now())
        before = self.store.events.list(coordinator.run_id)
        self.assertEqual(coordinator.cancel(at=self.now()), ())
        self.assertEqual(self.store.events.list(coordinator.run_id), before)

    def test_handoff_migration_preserves_v4_ownership_and_rolls_back_failure(self) -> None:
        coordinator = self.coordinator()
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE run_reports; DROP TABLE combined_check_results; "
            "DROP TABLE run_validations; "
            "DROP TABLE integration_steps; DROP TABLE integrations; DROP TABLE change_bundles; "
            "DROP TABLE handoff_deliveries; DROP TABLE handoff_snapshots; "
            "DROP TABLE handoff_failures; DROP TABLE coordinator_requests; "
            "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DELETE FROM schema_migrations WHERE version>=5; PRAGMA user_version=4;"
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
        )
        with Database(self.config.state_dir, read_only=True) as database:
            self.assertEqual(database.connection.execute("PRAGMA user_version").fetchone()[0], 4)
            self.assertEqual(Store(database).runs.get(coordinator.run_id).id, coordinator.run_id)
        resource = files("ai_orchestrator.storage").joinpath("migrations/005_handoffs.sql")
        with patch("ai_orchestrator.storage.database.files") as mocked:
            mocked.return_value.joinpath.return_value.read_text.return_value = (
                resource.read_text() + "\nINVALID SQL;\n"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 4)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='handoff_snapshots'"
            ).fetchone()
        )
        with Database(self.config.state_dir) as database:
            self.assertEqual(
                database.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertEqual(database.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(
                database.connection.execute(
                    "SELECT owner_id FROM coordinators WHERE run_id=?", (str(coordinator.run_id),)
                ).fetchone()[0],
                str(coordinator.owner_id),
            )
