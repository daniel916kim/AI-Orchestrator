"""Goal admission, immutable review decisions and crash-safe graph materialization."""

import hashlib
import json
import sqlite3
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import suppress
from dataclasses import replace
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

import test_submission
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain.models import Attempt, AttemptRef, Session, SessionRole, Task, Workspace
from ai_orchestrator.domain.planning import GoalSpec, RunPhase
from ai_orchestrator.domain.states import RunState, TaskState
from ai_orchestrator.orchestration.coordinator import Coordinator, OwnershipError
from ai_orchestrator.orchestration.plan_acceptance import Planning, _publish, admit_goal
from ai_orchestrator.orchestration.planning import parse_goal
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.orchestration.submission import (
    RunSpec,
    SpecificationError,
    TaskSpec,
    admit_submission,
    materialize_graph,
    prepare_submission,
    select_graph,
)
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import inspect_plan, inspect_run, list_runs
from ai_orchestrator.storage.repositories import StaleRecord, Store


class PlanningPersistenceTests(unittest.TestCase):
    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    spec: TaskSpec
    commit: str

    def setUp(self) -> None:
        test_submission.SubmissionTests.setUp(self)  # type: ignore[arg-type]
        version = patch("ai_orchestrator.adapters.selection.verify_version")
        version.start()
        self.addCleanup(version.stop)
        self.goal: GoalSpec = parse_goal(
            {
                "schema_version": 4,
                "goal": "Produce and consume artifacts",
                "repository": str(self.repo),
                "base_revision": "HEAD",
                "allowed_profiles": ["codex"],
                "planner": {"profile": "codex", "active_seconds": 10},
                "synthesis": {"profile": "codex", "active_seconds": 7},
                "requirements": {"forced_cleanup": False},
            },
            base_dir=self.root,
        )
        self.request_id = uuid4()
        self.owner_id = uuid4()
        self.admitted = admit_goal(
            self.goal, self.config, self.store, request_id=self.request_id, owner_id=self.owner_id
        )
        self.coordinator = Coordinator(self.store, self.admitted.id, self.owner_id)
        self.planning = Planning(self.coordinator, self.config)
        self.proposal_id = uuid4()
        self.raw = json.dumps(
            {
                "schema_version": 1,
                "tasks": [
                    {"key": "planner", "brief": "Write data", "artifact_paths": ["data.txt"]},
                    {
                        "key": "consumer",
                        "brief": "Use data",
                        "artifact_paths": ["result.txt"],
                        "dependencies": ["planner"],
                        "artifact_inputs": [
                            {
                                "dependency": "planner",
                                "artifact": "data.txt",
                                "input_path": ".ai-orchestrator-inputs/data.txt",
                            }
                        ],
                    },
                ],
            }
        ).encode()
        self.digest = hashlib.sha256(self.raw).hexdigest()

    def review(self) -> None:
        self.planning.capture_proposal(self.proposal_id, self.raw)
        self.planning.validate(self.proposal_id)

    def accept(self) -> tuple[Task, ...]:
        return self.planning.accept(self.proposal_id, 1, self.digest, operator="fixture-user").tasks

    def count(self, table: str) -> int:
        return int(self.db.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0])

    def test_offline_proposal_view_is_verified_bounded_and_side_effect_free(self) -> None:
        proposal = json.loads(self.raw)
        # Unicode escaping makes the presentation larger than the saved bounded artifact.
        for task in proposal["tasks"]:
            task["brief"] = "\U00010000" * 7500
        self.raw = json.dumps(proposal, ensure_ascii=False).encode()
        self.review()
        before = self.db.path.read_bytes()
        with (
            patch("shutil.which", side_effect=AssertionError("no discovery")),
            patch("ai_orchestrator.storage.database.private_directory", side_effect=AssertionError),
            Database(self.config.state_dir, read_only=True) as db,
        ):
            store = Store(db)
            saved = inspect_plan(store, self.admitted.id)
            self.assertEqual(saved["proposal_id"], str(self.proposal_id))
            validation = saved["validation"]
            assert isinstance(validation, dict)
            self.assertTrue(validation["valid"])
            self.assertLessEqual(len(json.dumps(saved, ensure_ascii=True).encode()), 240 * 1024)
            self.assertTrue(saved["omitted"])
            planning = list_runs(store)[0]["planning"]
            assert isinstance(planning, dict)
            self.assertTrue(planning["pending_review"])
        self.assertEqual(before, self.db.path.read_bytes())
        reference = saved["artifact_path"]
        assert isinstance(reference, str)
        path = self.db.paths.root / reference
        path.chmod(0o600)
        path.write_bytes(b"changed")
        with self.assertRaises(ValueError):
            inspect_plan(self.store, self.admitted.id)

    def test_invalid_saved_proposal_preserves_readable_validation_diagnostics(self) -> None:
        raw = b"{truncated\x1b[31m"
        self.planning.capture_proposal(self.proposal_id, raw)
        with self.assertRaises(ValueError):
            self.planning.validate(self.proposal_id)
        saved = inspect_plan(self.store, self.admitted.id)
        validation = saved["validation"]
        assert isinstance(validation, dict)
        self.assertFalse(validation["valid"])
        self.assertEqual(saved["proposal_text"], raw.decode())
        self.assertIn("\\u001b", json.dumps(saved, ensure_ascii=True))
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_admission_holds_original_slot_and_request_identity(self) -> None:
        self.assertEqual(self.count("runs"), 1)
        self.assertEqual(self.count("tasks"), 0)
        self.assertEqual(self.count("run_submissions"), 0)
        self.assertEqual(self.planning.authority().specification.base_revision, self.commit)
        self.assertEqual(self.coordinator.inspect()[1].phase, "planning")
        self.assertFalse(self.coordinator.reserve_ready(at=datetime.now(UTC)))
        with patch(
            "ai_orchestrator.orchestration.plan_acceptance.normalize_authority",
            side_effect=AssertionError,
        ):
            self.assertEqual(
                admit_goal(
                    self.goal, self.config, self.store, request_id=self.request_id, owner_id=uuid4()
                ),
                self.admitted,
            )
        with self.assertRaises(StaleRecord):
            admit_goal(
                replace(self.goal, goal="different"),
                self.config,
                self.store,
                request_id=self.request_id,
                owner_id=self.owner_id,
            )
        with self.assertRaises(SpecificationError):
            admit_submission(
                RunSpec.from_mapping(self.spec.to_mapping(), base_dir=self.root),
                self.config,
                self.store,
                request_id=uuid4(),
            )
        with self.assertRaises(SpecificationError):
            admit_goal(
                self.goal, self.config, self.store, request_id=uuid4(), owner_id=self.owner_id
            )

    def test_role_identity_and_worker_keys_are_separate(self) -> None:
        role = self.planning.prepare_role(SessionRole.PLANNER, provenance={"context_digest": "abc"})
        self.assertEqual(role.role, SessionRole.PLANNER)
        self.assertEqual(self.store.tasks.get(role.id), role)
        self.assertEqual(
            self.planning.prepare_role(SessionRole.PLANNER, provenance={"context_digest": "abc"}),
            role,
        )
        with self.assertRaises(StaleRecord):
            self.planning.prepare_role(
                SessionRole.PLANNER, provenance={"context_digest": "changed"}
            )
        with self.assertRaises(StaleRecord):
            self.planning.role_prepared(role.id)
        self.assertFalse(self.coordinator._tasks())
        self.review()
        workers = self.accept()
        self.assertEqual(len(self.coordinator._tasks()), 2)
        self.assertTrue(all(task.role is SessionRole.WORKER for task in workers))
        self.assertNotIn(role.id, {task.id for task in workers})
        with self.assertRaises(sqlite3.IntegrityError):
            self.db.connection.execute(
                "INSERT INTO submitted_tasks VALUES (?,?,?,?,?,?)",
                (str(role.id), str(self.admitted.id), "role-key", 2, 2, "{}"),
            )
        with self.assertRaises(StaleRecord):
            self.planning.prepare_role(SessionRole.SYNTHESIS)
        role_record = self.db.connection.execute("SELECT * FROM role_executions").fetchone()
        self.assertEqual(role_record["active_seconds"], 10)
        self.assertEqual(
            json.loads(role_record["provenance"])["envelope_digest"],
            self.planning.authority().fingerprint(),
        )

    def test_review_and_atomic_same_run_acceptance(self) -> None:
        self.review()
        self.assertEqual(self.coordinator.inspect()[1].phase, "proposal_review")
        self.assertEqual(self.coordinator.inspect()[2].occupied_sessions, 0)
        self.assertEqual(self.count("submitted_tasks"), 0)
        self.assertFalse(self.coordinator.reserve_ready(at=datetime.now(UTC)))

        def materialize(*args: object, **kwargs: object) -> tuple[Task, ...]:
            # Another connection can observe only the pre-acceptance graph.
            with Database(self.config.state_dir, read_only=True) as db:
                self.assertEqual(
                    db.connection.execute("SELECT count(*) FROM submitted_tasks").fetchone()[0], 0
                )
            return materialize_graph(*args, **kwargs)  # type: ignore[arg-type]

        with patch(
            "ai_orchestrator.orchestration.plan_acceptance.materialize_graph",
            side_effect=materialize,
        ):
            tasks = self.accept()
        self.assertEqual(self.count("runs"), 1)
        self.assertEqual(self.count("start_requests"), 1)
        self.assertEqual(self.count("submitted_tasks"), 2)
        self.assertEqual(self.count("task_gates"), 2)
        self.assertEqual(self.count("client_selections"), 2)
        self.assertEqual(self.count("attempts"), 0)
        row = self.planning.records.get(self.admitted.id)
        self.assertEqual(row["phase"], "worker_execution")
        self.assertEqual(row["accepted_proposal_id"], str(self.proposal_id))
        graph = self.db.connection.execute(
            "SELECT digest,base_commit FROM run_submissions"
        ).fetchone()
        self.assertEqual(row["accepted_graph_digest"], graph["digest"])
        self.assertEqual(graph["base_commit"], self.commit)
        self.assertEqual(self.accept(), tasks)
        self.assertEqual(len(self.coordinator.reserve_ready(at=datetime.now(UTC))), 1)
        self.assertFalse(self.coordinator.reserve_ready(at=datetime.now(UTC)))

    def test_role_preparation_completion_uses_existing_ownership_records(self) -> None:
        task = self.planning.prepare_role(SessionRole.PLANNER)
        owner = AttemptRef(self.admitted.id, task.id, uuid4())
        workspace = Workspace(
            uuid4(), owner, self.db.paths.directory("role-workspace"), self.commit, "role"
        )
        session = Session(uuid4(), owner)
        attempt = Attempt(owner, self.config.clients[0].id, workspace.id, task.criteria)
        self.store.attempts.create(attempt, workspace, session, at=datetime.now(UTC))
        self.planning.role_prepared(task.id)
        row = self.db.connection.execute(
            "SELECT state FROM planning_operations WHERE id=?", (str(task.id),)
        ).fetchone()
        self.assertEqual(row["state"], "completed")
        with self.assertRaises(StaleRecord):
            self.planning.role_prepared(task.id)
        self.assertTrue(Reconciliation(self.store, str(uuid4())).startup())
        record = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='attempts'"
        ).fetchone()
        self.assertEqual(record["task_id"], str(task.id))

    def test_review_waits_for_real_capacity_and_cleanup(self) -> None:
        self.planning.capture_proposal(self.proposal_id, self.raw)
        work = self.coordinator.reserve_work("git", at=datetime.now(UTC))
        assert work is not None
        with self.assertRaises(StaleRecord):
            self.planning.validate(self.proposal_id)
        self.assertEqual(self.planning.records.get(self.admitted.id)["phase"], "planning")
        self.coordinator.finish_work(work, cleanup_confirmed=True, at=datetime.now(UTC))
        self.planning.validate(self.proposal_id)
        work = self.coordinator.reserve_work("validation", at=datetime.now(UTC))
        assert work is not None
        with self.assertRaises(StaleRecord):
            self.accept()
        self.coordinator.finish_work(work, cleanup_confirmed=False, at=datetime.now(UTC))
        with self.assertRaises(StaleRecord):
            self.accept()
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_automatic_acceptance_requires_original_authorization(self) -> None:
        self.review()
        with self.assertRaises(SpecificationError):
            self.planning.accept(
                self.proposal_id, 1, self.digest, operator="supervisor", automatic=True
            )
        self.assertEqual(self.count("submitted_tasks"), 0)
        self.assertEqual(len(self.accept()), 2)

    def test_rejection_does_not_require_client_reselection(self) -> None:
        self.review()
        with patch(
            "ai_orchestrator.orchestration.plan_acceptance.select_graph",
            side_effect=AssertionError("no client discovery"),
        ):
            self.planning.reject(self.proposal_id, 1, self.digest, operator="fixture-user")
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_stale_and_changed_review_targets_fail(self) -> None:
        self.review()
        for revision, digest in ((0, self.digest), (2, self.digest), (1, "0" * 64)):
            with self.assertRaises(StaleRecord):
                self.planning.accept(self.proposal_id, revision, digest, operator="fixture-user")
        with self.assertRaises(KeyError):
            self.planning.accept(uuid4(), 1, self.digest, operator="fixture-user")
        self.accept()
        with self.assertRaises(StaleRecord):
            self.planning.reject(self.proposal_id, 1, self.digest, operator="fixture-user")
        with self.assertRaises(StaleRecord):
            self.planning.accept(self.proposal_id, 1, self.digest, operator="different-user")

    def test_proposal_capture_is_exact_and_immutable(self) -> None:
        self.planning.capture_proposal(self.proposal_id, self.raw)
        self.planning.capture_proposal(self.proposal_id, self.raw)
        with self.assertRaises(StaleRecord):
            self.planning.capture_proposal(self.proposal_id, self.raw + b" ")
        with self.assertRaises(StaleRecord):
            self.planning.capture_proposal(uuid4(), self.raw)
        row = self.planning.records.proposal(self.admitted.id, self.proposal_id)
        self.assertEqual((self.db.paths.root / row["artifact_path"]).read_bytes(), self.raw)
        self.assertEqual(self.count("plan_proposals"), 1)

    def test_invalid_proposal_preserves_failure_and_never_creates_graph(self) -> None:
        raw = b'{"schema_version":1,"schema_version":1,"tasks":[]}'
        self.planning.capture_proposal(self.proposal_id, raw)
        with self.assertRaises(SpecificationError):
            self.planning.validate(self.proposal_id)
        row = self.planning.records.proposal(self.admitted.id, self.proposal_id)
        self.assertFalse(json.loads(row["validation"])["valid"])
        self.assertEqual(self.count("submitted_tasks"), 0)
        self.assertEqual(
            self.db.connection.execute(
                "SELECT count(*) FROM planning_operations WHERE state='failed'"
            ).fetchone()[0],
            1,
        )
        with self.assertRaises(StaleRecord):
            self.planning.accept(
                self.proposal_id, 0, hashlib.sha256(raw).hexdigest(), operator="fixture-user"
            )

    def test_artifact_and_profile_drift_block_acceptance(self) -> None:
        self.review()
        profile = replace(self.config.clients[0], arguments=("changed",))
        self.planning.config = replace(self.config, clients=(profile,))
        with self.assertRaises(ConfigurationError):
            self.accept()
        self.planning.config = self.config
        row = self.planning.records.proposal(self.admitted.id, self.proposal_id)
        path = self.db.paths.root / row["artifact_path"]
        path.chmod(0o600)
        path.write_bytes(self.raw + b" ")
        with self.assertRaises(ValueError):
            self.accept()
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_rejection_ends_run_without_dispatch(self) -> None:
        self.review()
        self.planning.reject(self.proposal_id, 1, self.digest, operator="fixture-user")
        self.planning.reject(self.proposal_id, 1, self.digest, operator="fixture-user")
        self.assertEqual(self.planning.records.get(self.admitted.id)["phase"], "rejected")
        self.assertEqual(self.store.runs.get(self.admitted.id).state, RunState.CANCELLED)
        self.assertEqual(self.count("submitted_tasks"), 0)
        self.assertEqual(self.count("dispatch_reservations"), 0)

    def test_review_reads_saved_graph_and_selection_without_discovery(self) -> None:
        self.review()
        with (
            patch(
                "ai_orchestrator.orchestration.plan_acceptance.select_graph",
                side_effect=AssertionError,
            ),
            patch(
                "ai_orchestrator.orchestration.plan_acceptance.inspect_repository",
                side_effect=AssertionError,
            ),
        ):
            review = self.planning.review(self.proposal_id)
        self.assertEqual(review["digest"], self.digest)
        self.assertEqual(review["revision"], 1)
        self.assertEqual(review["envelope_digest"], self.planning.authority().fingerprint())
        graph = review["graph"]
        assert isinstance(graph, dict)
        self.assertEqual(len(graph["tasks"]), 2)
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_saved_graph_cannot_change_before_dispatch(self) -> None:
        self.review()
        self.accept()
        self.assertEqual(len(self.planning.accepted_graph().tasks), 2)
        row = self.db.connection.execute("SELECT specification FROM run_submissions").fetchone()
        graph = json.loads(row["specification"])
        graph["tasks"][0]["brief"] = "Changed after acceptance"
        with self.db.transaction():
            self.db.connection.execute(
                "UPDATE run_submissions SET specification=?", (json.dumps(graph),)
            )
        with self.assertRaises(StaleRecord):
            self.planning.accepted_graph()

    def test_composed_worker_brief_must_fit_before_materialization(self) -> None:
        self.coordinator.cancel(at=datetime.now(UTC))
        goal = replace(
            self.goal, planning_limits=replace(self.goal.planning_limits, brief_bytes=1500)
        )
        run = admit_goal(goal, self.config, self.store, request_id=uuid4(), owner_id=self.owner_id)
        planning = Planning(Coordinator(self.store, run.id, self.owner_id), self.config)
        identity = uuid4()
        planning.capture_proposal(identity, self.raw)
        with self.assertRaises(SpecificationError):
            planning.validate(identity)
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_missing_recorded_base_blocks_acceptance(self) -> None:
        self.review()
        with (
            patch(
                "ai_orchestrator.orchestration.plan_acceptance.inspect_repository",
                side_effect=ValueError,
            ),
            self.assertRaises(ValueError),
        ):
            self.accept()
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_cancel_during_acceptance_fences_materialization(self) -> None:
        self.review()

        def cancel(spec: RunSpec, config: AppConfig) -> object:
            selected = select_graph(spec, config)
            self.coordinator.cancel(at=datetime.now(UTC))
            return selected

        with patch(
            "ai_orchestrator.orchestration.plan_acceptance.select_graph", side_effect=cancel
        ):
            with self.assertRaises(ValueError):
                self.accept()
        self.assertEqual(self.count("submitted_tasks"), 0)
        self.assertEqual(self.planning.records.get(self.admitted.id)["phase"], "cancelled")

    def test_ownership_loss_during_acceptance_fences_materialization(self) -> None:
        self.review()

        def lose(spec: RunSpec, config: AppConfig) -> object:
            selected = select_graph(spec, config)
            self.coordinator.lose_ownership(at=datetime.now(UTC))
            return selected

        with patch("ai_orchestrator.orchestration.plan_acceptance.select_graph", side_effect=lose):
            with self.assertRaises(OwnershipError):
                self.accept()
        self.assertEqual(self.count("submitted_tasks"), 0)

    def test_cancel_in_planning_also_cancels_internal_role(self) -> None:
        task = self.planning.prepare_role(SessionRole.PLANNER)
        self.coordinator.cancel(at=datetime.now(UTC))
        self.assertEqual(self.store.tasks.get(task.id).state, TaskState.CANCELLED)
        with self.assertRaises(ValueError):
            self.planning.capture_proposal(self.proposal_id, self.raw)

    def test_acceptance_event_failure_rolls_back_complete_graph(self) -> None:
        self.review()
        event = self.coordinator._event

        def fail(code: str, *args: object) -> None:
            if code == "proposal_accepted":
                raise RuntimeError("crash before commit")
            event(code, *args)  # type: ignore[arg-type]

        with patch.object(self.coordinator, "_event", side_effect=fail):
            with self.assertRaises(RuntimeError):
                self.accept()
        for table in (
            "submitted_tasks",
            "tasks",
            "task_gates",
            "client_selections",
            "run_submissions",
        ):
            self.assertEqual(self.count(table), 0, table)
        self.assertEqual(self.planning.records.get(self.admitted.id)["phase"], "proposal_review")
        self.assertIsNone(
            self.planning.records.proposal(self.admitted.id, self.proposal_id)["decision"]
        )
        self.assertEqual(self.count("dispatch_reservations"), 0)
        self.assertEqual(len(self.accept()), 2)

    def test_capture_crashes_retain_intent_without_partial_graph(self) -> None:
        for after_publication in (False, True):
            identity = uuid4()

            def crash(path: Path, raw: bytes, after_publication: bool = after_publication) -> None:
                if after_publication:
                    _publish(path, raw)
                raise RuntimeError("crash during publication")

            with patch("ai_orchestrator.orchestration.plan_acceptance._publish", side_effect=crash):
                with self.assertRaises(RuntimeError):
                    self.planning.capture_proposal(identity, self.raw)
            self.assertEqual(self.count("plan_proposals"), 0)
            self.assertEqual(self.count("submitted_tasks"), 0)
            operation = self.db.connection.execute(
                "SELECT state FROM planning_operations WHERE id=?", (str(identity),)
            ).fetchone()
            self.assertEqual(operation["state"], "intent")
        self.assertTrue(Reconciliation(self.store, str(uuid4())).startup())
        operations = self.db.connection.execute(
            "SELECT count(*) FROM recovery_records WHERE resource_kind='planning_operations'"
        ).fetchone()[0]
        self.assertEqual(operations, 2)
        with self.assertRaises((ValueError, OwnershipError)):
            self.planning.capture_proposal(uuid4(), self.raw)

    def test_restart_preserves_complete_graph_and_forbids_dispatch(self) -> None:
        self.review()
        tasks = self.accept()
        before = self.planning.records.get(self.admitted.id)["accepted_graph_digest"]
        recovery = Reconciliation(self.store, str(uuid4()))
        with patch.object(
            recovery, "_filesystem_inventory", side_effect=RuntimeError("second crash")
        ):
            with self.assertRaises(RuntimeError):
                recovery.startup()
        self.assertTrue(Reconciliation(self.store, str(uuid4())).startup())
        self.assertEqual(
            self.planning.records.get(self.admitted.id)["accepted_graph_digest"], before
        )
        self.assertEqual(
            self.accept(), tasks
        )  # Saved response is safe to replay; execution is not.
        with self.assertRaises(OwnershipError):
            self.coordinator.reserve_ready(at=datetime.now(UTC))
        self.assertEqual(self.count("dispatch_reservations"), 0)
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='planning_runs'"
        ).fetchone()
        self.assertEqual(row["outcome"], "interrupted")
        self.assertEqual(json.loads(row["evidence"])["accepted_graph_digest"], before)

    def test_concurrent_identical_acceptance_materializes_once(self) -> None:
        self.review()
        barrier = threading.Barrier(2)

        def selected(spec: RunSpec, config: AppConfig) -> object:
            value = select_graph(spec, config)
            barrier.wait(timeout=10)
            return value

        def accept() -> tuple[UUID, ...]:
            with Database(self.config.state_dir) as db:
                planning = Planning(
                    Coordinator(Store(db), self.admitted.id, self.owner_id), self.config
                )
                result = planning.accept(self.proposal_id, 1, self.digest, operator="fixture-user")
                return tuple(task.id for task in result.tasks)

        with patch(
            "ai_orchestrator.orchestration.plan_acceptance.select_graph", side_effect=selected
        ):
            with ThreadPoolExecutor(max_workers=2) as pool:
                futures = [pool.submit(accept) for _ in range(2)]
                results = [future.result(timeout=15) for future in futures]
        self.assertEqual(results[0], results[1])
        self.assertEqual(self.count("submitted_tasks"), 2)
        self.assertEqual(self.count("task_gates"), 2)

    def test_cancel_before_workers_frees_the_run_slot(self) -> None:
        self.review()
        self.coordinator.cancel(at=datetime.now(UTC))
        self.assertEqual(self.store.runs.get(self.admitted.id).state, RunState.CANCELLED)
        admit_goal(self.goal, self.config, self.store, request_id=uuid4(), owner_id=self.owner_id)

    def test_published_outcome_closes_the_phase(self) -> None:
        self.review()
        for task in self.accept():
            self.store.tasks.transition(task, TaskState.CANCELLED, at=datetime.now(UTC))
        validator = RunValidator(self.coordinator, threading.Event())
        validator.validate()
        validator.publish()
        state = self.store.runs.get(self.admitted.id).state
        self.assertNotIn(state, (RunState.PENDING, RunState.RUNNING))
        self.assertIn(
            self.planning.records.get(self.admitted.id)["phase"], ("complete", "cancelled")
        )

    def test_reconciled_restart_frees_the_run_slot(self) -> None:
        self.planning.prepare_role(SessionRole.PLANNER)
        recovery = Reconciliation(self.store, str(uuid4()))
        self.assertTrue(recovery.startup())
        query = "SELECT id,revision FROM recovery_records WHERE hold=1"
        for _ in range(3):
            for row in self.db.connection.execute(query).fetchall():
                with suppress(ValueError):  # Logical records release after operations.
                    recovery.reconcile(row["id"], row["revision"])
        self.assertFalse(self.db.connection.execute(query).fetchall())
        self.assertEqual(self.planning.records.get(self.admitted.id)["phase"], "interrupted")
        admit_goal(self.goal, self.config, self.store, request_id=uuid4(), owner_id=self.owner_id)

    def test_phase_compare_and_set_and_synthesis_provenance(self) -> None:
        self.review()
        self.accept()
        record = self.planning.records.get(self.admitted.id)
        with self.db.transaction():
            with self.assertRaises(StaleRecord):
                self.planning.records.transition(
                    self.admitted.id,
                    RunPhase.WORKER_EXECUTION,
                    record["revision"] - 1,
                    RunPhase.INTEGRATION_VALIDATION,
                )
            self.planning.records.transition(
                self.admitted.id,
                RunPhase.WORKER_EXECUTION,
                record["revision"],
                RunPhase.INTEGRATION_VALIDATION,
            )
        record = self.planning.records.get(self.admitted.id)
        with self.db.transaction():
            self.planning.records.transition(
                self.admitted.id,
                RunPhase.INTEGRATION_VALIDATION,
                record["revision"],
                RunPhase.SYNTHESIS,
            )
        task = self.planning.prepare_role(
            SessionRole.SYNTHESIS, provenance={"checkpoint": self.commit}
        )
        self.assertEqual(task.role, SessionRole.SYNTHESIS)
        row = self.db.connection.execute(
            "SELECT * FROM role_executions WHERE task_id=?", (str(task.id),)
        ).fetchone()
        provenance = json.loads(row["provenance"])
        self.assertEqual(
            provenance["accepted_graph_digest"],
            self.planning.records.get(self.admitted.id)["accepted_graph_digest"],
        )
        self.assertEqual(provenance["context"]["checkpoint"], self.commit)


class PlanningMigrationTests(unittest.TestCase):
    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    spec: TaskSpec

    setUp = test_submission.SubmissionTests.setUp

    def test_populated_phase_five_migration_and_offline_reads(self) -> None:
        admitted = admit_submission(
            RunSpec.from_mapping(self.spec.to_mapping(), base_dir=self.root),
            self.config,
            self.store,
            request_id=uuid4(),
        )
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=datetime.now(UTC))
        dispatch = coordinator.reserve_ready(at=datetime.now(UTC))[0]
        prepared = prepare_submission(self.spec, self.config, self.store, dispatch=dispatch)
        before = tuple(self.db.connection.execute("SELECT * FROM coordinators").fetchone())
        ddl = (
            files("ai_orchestrator.storage")
            .joinpath("migrations/004_dispatch_policy.sql")
            .read_text()
            .split("CREATE TABLE task_gates")[0]
        )
        ddl = ddl.replace("coordinators", "phase5_coordinators")
        self.db.connection.execute("PRAGMA foreign_keys=OFF")
        self.db.connection.executescript(
            PLANNING_DOWNGRADE
            + ddl
            + "INSERT INTO phase5_coordinators SELECT * FROM coordinators; "
            "DROP TABLE coordinators; ALTER TABLE phase5_coordinators RENAME TO coordinators; "
            "DELETE FROM schema_migrations WHERE version=14; PRAGMA user_version=13;"
        )
        self.db.connection.execute("PRAGMA foreign_keys=ON")
        payload = self.db.connection.execute("SELECT payload FROM tasks").fetchone()[0]
        legacy = json.loads(payload)
        del legacy["record"]["role"]
        self.db.connection.execute("UPDATE tasks SET payload=?", (json.dumps(legacy),))
        with Database(self.config.state_dir, read_only=True) as db:
            self.assertEqual(db.connection.execute("PRAGMA user_version").fetchone()[0], 13)
            self.assertEqual(Store(db).tasks.get(prepared.task.id), prepared.task)
            self.assertTrue(inspect_run(Store(db), prepared.run.id)["attempts"])
        with Database(self.config.state_dir) as db:
            self.assertEqual(Store(db).tasks.get(prepared.task.id), prepared.task)
            self.assertEqual(db.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(
                tuple(db.connection.execute("SELECT * FROM coordinators").fetchone()), before
            )
            self.assertEqual(
                db.connection.execute("SELECT count(*) FROM dispatch_reservations").fetchone()[0], 1
            )
            self.assertEqual(
                db.connection.execute("SELECT count(*) FROM planning_runs").fetchone()[0], 0
            )

    def test_migration_failure_rolls_back_populated_phase_five_state(self) -> None:
        prepared = prepare_submission(self.spec, self.config, self.store)
        self.db.connection.executescript(
            PLANNING_DOWNGRADE
            + "DELETE FROM schema_migrations WHERE version=14; PRAGMA user_version=13;"
            "CREATE TABLE plan_proposals (collision TEXT);"
        )
        with self.assertRaises(sqlite3.OperationalError):
            Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 13)
        self.assertNotIn(
            "role", [row["name"] for row in self.db.connection.execute("PRAGMA table_info(tasks)")]
        )
        self.assertEqual(self.store.runs.get(prepared.run.id), prepared.run)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )
