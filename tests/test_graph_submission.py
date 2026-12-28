"""Graph admission only: no sessions, workspaces, or real AI clients."""

import copy
import json
import sqlite3
import unittest
from dataclasses import replace
from importlib.resources import files
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import test_submission
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.models import UnsupportedCapability
from ai_orchestrator.domain.states import TaskState
from ai_orchestrator.orchestration.submission import (
    MAX_EDGES,
    MAX_FIELD_BYTES,
    MAX_SPEC_BYTES,
    MAX_TASKS,
    AdmittedSubmission,
    RunSpec,
    SpecificationError,
    TaskSpec,
    admit_submission,
    prepare_submission,
)
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import SCHEMA_VERSION, Database
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.repositories import Store


class GraphTests(unittest.TestCase):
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
            "goal": "Produce and consume artifacts",
            "repository": str(self.repo),
            "base_revision": "HEAD",
            "client_profile": "codex",
            "requirements": {"forced_cleanup": False},
            "tasks": [
                {
                    "key": "consumer",
                    "brief": "Read input and write result.txt",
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
                {"key": "producer", "brief": "Write data.txt", "artifact_paths": ["data.txt"]},
            ],
            "combined_checks": [{"name": "combined", "argv": ["program", "literal;arg"]}],
        }

    def parse(self, mapping: dict[str, Any] | None = None) -> RunSpec:
        return RunSpec.from_mapping(
            self.mapping() if mapping is None else mapping, base_dir=self.root
        )

    def admit(
        self, spec: RunSpec | None = None, identity: UUID | None = None
    ) -> AdmittedSubmission:
        return admit_submission(
            self.parse() if spec is None else spec,
            self.config,
            self.store,
            request_id=identity or uuid4(),
        )

    def test_explicit_mixed_profiles_use_registry_preflight(self) -> None:
        from ai_orchestrator.adapters.claude_profile import (
            OBSERVED_CAPABILITIES as CLAUDE_CAPABILITIES,
        )
        from ai_orchestrator.adapters.claude_profile import TESTED_VERSION as CLAUDE_VERSION
        from ai_orchestrator.domain.models import ContainerSettings, CredentialLayout

        claude = replace(
            self.config.clients[0],
            id=uuid4(),
            name="second-client",
            adapter_kind="claude",
            tested_versions=(CLAUDE_VERSION,),
            capabilities=CLAUDE_CAPABILITIES,
            container=ContainerSettings(
                "sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53",
                self.root / "engine.sock",
                "/usr/local/bin/claude",
                "fixture-login",
                credential_layout=CredentialLayout.CLAUDE,
            ),
        )
        self.config = replace(self.config, clients=(*self.config.clients, claude))
        mapping = self.mapping()
        mapping["tasks"][0]["client_profile"] = claude.name
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
        ):
            admitted = self.admit(self.parse(mapping))
        self.assertEqual(len(admitted.tasks), 2)
        profile = self.store.profiles.get(claude.id)
        self.assertEqual(profile.adapter_kind, "claude")
        self.assertEqual(
            self.db.connection.execute("SELECT COUNT(*) FROM sessions").fetchone()[0], 0
        )
        self.assertEqual(
            self.db.connection.execute("SELECT COUNT(*) FROM workspaces").fetchone()[0], 0
        )

    def assert_empty(self) -> None:
        for table in (
            "runs",
            "tasks",
            "task_dependencies",
            "start_requests",
            "run_submissions",
            "submitted_tasks",
            "client_profiles",
            "attempts",
            "sessions",
            "workspaces",
        ):
            self.assertEqual(
                self.db.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0, table
            )
        self.assertFalse((self.config.state_dir / "runs").exists())

    def test_roundtrip_normalization_and_order(self) -> None:
        spec = self.parse()
        self.assertEqual(RunSpec.from_mapping(spec.to_mapping(), base_dir=self.root), spec)
        self.assertEqual(spec.topological_keys(), ("producer", "consumer"))
        mapping = self.mapping()
        mapping["limits"] = {"active_seconds_per_task": 90}
        first = self.parse(mapping)
        mapping["limits"]["active_seconds_per_task"] = 90.0
        self.assertEqual(first.fingerprint(), self.parse(mapping).fingerprint())
        path = self.root / "graph.json"
        path.write_text(json.dumps(mapping))
        self.assertEqual(RunSpec.load(path), self.parse(mapping))
        # A graph is never reinterpreted as a v1 execution spec.
        with self.assertRaises(SpecificationError):
            TaskSpec.load(path)

    def test_inherited_defaults_and_supported_overrides(self) -> None:
        mapping = self.mapping()
        mapping["limits"] = {
            "max_sessions": 1,
            "active_seconds_per_task": 90,
            "transcript_bytes_per_session": 500,
        }
        mapping["tasks"][0]["limits"] = {"active_seconds_per_task": 45}
        spec = self.parse(mapping)
        self.assertEqual(spec.tasks[0].execution.limits.active_seconds_per_task, 45)
        self.assertEqual(spec.tasks[0].execution.limits.transcript_bytes_per_session, 500)
        self.assertEqual(spec.tasks[1].execution.limits.active_seconds_per_task, 90)
        self.assertFalse(spec.tasks[0].execution.requirements.forced_cleanup)
        self.assertEqual(self.admit(spec).run.limits.max_sessions, 1)

    def test_reject_malformed_graphs_before_allocation(self) -> None:
        value: Any
        cases = []
        for task_value in ([], "tasks", [self.mapping()["tasks"][0]]):
            cases.append(self.mapping() | {"tasks": task_value})
        for field, value in (
            ("schema_version", True),
            ("schema_version", 4),
            ("goal", ""),
            ("unknown", True),
            ("limits", {"max_sessions": None}),
            ("limits", {"max_sessions": True}),
            ("limits", {"max_sessions": 0}),
        ):
            cases.append(self.mapping() | {field: value})
        mutations = [
            ("key", "producer"),
            ("key", "another-run/task"),
            ("dependencies", ["producer", "producer"]),
            ("dependencies", ["consumer"]),
            ("dependencies", ["missing"]),
            ("dependencies", "producer"),
            ("source_mode", "dependencies"),
            ("repository", "/other"),
            ("base_revision", "other"),
            ("run_id", str(uuid4())),
            ("checks", [{"name": "same", "argv": ["a"]}, {"name": "same", "argv": ["b"]}]),
        ]
        for field, value in mutations:
            mapping = self.mapping()
            mapping["tasks"][0][field] = value
            cases.append(mapping)
        cycle = self.mapping()
        cycle["tasks"][1]["dependencies"] = ["consumer"]
        cases.append(cycle)
        for mapping in cases:
            with self.subTest(mapping=mapping), self.assertRaises(SpecificationError):
                self.parse(mapping)
        self.assert_empty()

    def test_reject_invalid_artifact_bindings_and_collisions(self) -> None:
        cases = []
        for field, value in (
            ("dependency", "missing"),
            ("dependency", "consumer"),
            ("dependency", "another-run/producer"),
            ("artifact", "undeclared.txt"),
            ("input_path", "../escape"),
            ("input_path", "ordinary.txt"),
            ("input_path", ".ai-orchestrator-inputs"),
            ("input_path", ".ai-orchestrator-inputs/.git/config"),
            ("input_path", ".ai-orchestrator-inputs/.ai-orchestrator-final.txt"),
            ("run_id", str(uuid4())),
        ):
            mapping = self.mapping()
            mapping["tasks"][0]["artifact_inputs"][0][field] = value
            cases.append(mapping)
        for second in (
            ".ai-orchestrator-inputs/data.txt",
            ".ai-orchestrator-inputs/DATA.txt",
            ".ai-orchestrator-inputs/data.txt/child",
        ):
            mapping = self.mapping()
            binding = copy.deepcopy(mapping["tasks"][0]["artifact_inputs"][0])
            binding["input_path"] = second
            mapping["tasks"][0]["artifact_inputs"].append(binding)
            cases.append(mapping)
        for output in (
            ".ai-orchestrator-inputs/out",
            ".ai-orchestrator-inputs",
            ".git/config",
            ".ai-orchestrator/state",
            "result.txt/child",
        ):
            mapping = self.mapping()
            mapping["tasks"][0]["artifact_paths"].append(output)
            cases.append(mapping)
        undeclared = self.mapping()
        undeclared["tasks"][0]["dependencies"] = []
        cases.append(undeclared)
        for mapping in cases:
            with self.subTest(mapping=mapping), self.assertRaises(SpecificationError):
                self.parse(mapping)
        self.assert_empty()

    def test_bounded_graph_strings_edges_items_and_payload(self) -> None:
        mapping = self.mapping()
        mapping["tasks"] = [
            {
                "key": f"t{i}",
                "brief": "Write output",
                "artifact_paths": ["out"],
                "dependencies": [f"t{j}" for j in range(i)],
            }
            for i in range(24)
        ]
        self.assertGreater(sum(len(t["dependencies"]) for t in mapping["tasks"]), MAX_EDGES)
        cases = [mapping, self.mapping() | {"goal": "a" * (MAX_FIELD_BYTES + 1)}]
        for count, brief, artifacts in (
            (MAX_TASKS + 1, "small", ["out"]),
            (MAX_TASKS, "a" * 3000, ["out"]),
            (1, "small", [f"out{i}" for i in range(65)]),
        ):
            cases.append(
                self.mapping()
                | {
                    "tasks": [
                        {"key": f"t{i}", "brief": brief, "artifact_paths": artifacts}
                        for i in range(count)
                    ]
                }
            )
        for mapping in cases:
            with self.assertRaises(SpecificationError):
                self.parse(mapping)
        self.assert_empty()

    def test_atomic_admission_persists_graph_and_never_allocates_attempts(self) -> None:
        with patch("ai_orchestrator.orchestration.submission.create_workspace") as allocate:
            admitted = self.admit()
        allocate.assert_not_called()
        self.assertEqual(admitted.base_commit, self.commit)
        self.assertEqual(admitted.tasks[0].dependencies, (admitted.tasks[1].id,))
        self.assertTrue(all(task.state == TaskState.PENDING for task in admitted.tasks))
        self.assertFalse((self.config.state_dir / "runs").exists())
        for table in ("attempts", "sessions", "workspaces"):
            self.assertEqual(
                self.db.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0
            )
        rows = self.db.connection.execute(
            "SELECT task_key,topological_position FROM submitted_tasks ORDER BY position"
        ).fetchall()
        self.assertEqual([tuple(row) for row in rows], [("consumer", 1), ("producer", 0)])
        response = json.loads(
            self.db.connection.execute("SELECT response FROM start_requests").fetchone()[0]
        )
        self.assertEqual(
            response["result"],
            {"run_id": str(admitted.run.id), "admitted": True, "launched": False},
        )
        with Database(self.config.state_dir, read_only=True) as database:
            self.assertEqual(Store(database).tasks.get(admitted.tasks[0].id), admitted.tasks[0])
            self.assertEqual(inspect_run(Store(database), admitted.run.id)["attempts"], [])

    def test_duplicate_identity_does_not_resolve_moving_base_or_allocate_again(self) -> None:
        identity = uuid4()
        admitted = self.admit(identity=identity)
        (self.repo / "tracked.txt").write_text("later\n")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-qm", "later")
        with patch("ai_orchestrator.orchestration.submission.inspect_repository") as inspect:
            self.assertEqual(self.admit(identity=identity), admitted)
        inspect.assert_not_called()
        changed = self.mapping() | {"goal": "Different goal"}
        with self.assertRaises(SpecificationError):
            self.admit(self.parse(changed), identity)
        self.assertEqual(self.db.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 1)

    def test_admission_failure_rolls_back_identity_graph_profiles_and_events(self) -> None:
        for repository in (self.store.tasks, self.store.runs):
            method = "add_many" if repository is self.store.tasks else "add"
            with patch.object(repository, method, side_effect=sqlite3.IntegrityError("fixture")):
                with self.assertRaises(sqlite3.IntegrityError):
                    self.admit()
            self.assert_empty()
            self.assertEqual(
                self.db.connection.execute("SELECT count(*) FROM events").fetchone()[0], 0
            )
        self.db.connection.execute(
            "CREATE TRIGGER fail_graph BEFORE INSERT ON submitted_tasks "
            "BEGIN SELECT RAISE(ABORT, 'fixture'); END"
        )
        identity = uuid4()
        with self.assertRaises(sqlite3.IntegrityError):
            self.admit(identity=identity)
        self.assert_empty()
        self.db.connection.execute("DROP TRIGGER fail_graph")
        self.admit(identity=identity)

    def test_unsupported_requirements_are_rejected_before_repository_inspection(self) -> None:
        for option in ("live_input", "resume", "forced_cleanup", "deny_network"):
            mapping = self.mapping()
            mapping["tasks"][0]["requirements"] = {option: True}
            with patch("ai_orchestrator.orchestration.submission.inspect_repository") as inspect:
                with self.assertRaises(ValueError):
                    self.admit(self.parse(mapping))
            inspect.assert_not_called()
            self.assert_empty()

    def test_default_cleanup_requirement_remains_enforced(self) -> None:
        mapping = self.mapping()
        del mapping["requirements"]
        with self.assertRaises(UnsupportedCapability):
            self.admit(self.parse(mapping))
        self.assert_empty()

    def test_second_run_and_unresolved_reservation_are_rejected(self) -> None:
        admitted = self.admit()
        with self.assertRaises(SpecificationError):
            self.admit()
        self.assertEqual(self.admit(identity=admitted.request_id), admitted)

    def test_outer_transactions_and_wrong_store_are_rejected(self) -> None:
        with self.db.transaction(), self.assertRaises(SpecificationError):
            self.admit()
        with self.assertRaises(ValueError):
            admit_submission(
                self.parse(),
                replace(self.config, state_dir=self.root / "wrong"),
                self.store,
                request_id=uuid4(),
            )
        self.assert_empty()

    def test_legacy_specification_admits_as_one_node_with_identical_fingerprint(self) -> None:
        spec = RunSpec.from_mapping(self.spec.to_mapping(), base_dir=self.root)
        self.assertEqual(spec.fingerprint(), self.spec.fingerprint())
        self.assertEqual(spec.to_mapping(), self.spec.to_mapping())
        admitted = self.admit(spec)
        self.assertEqual(len(admitted.tasks), 1)
        self.assertEqual(admitted.tasks[0].criteria.artifact_paths, self.spec.artifact_paths)

    def test_legacy_phase2_history_remains_readable_without_migration(self) -> None:
        prepared = prepare_submission(self.spec, self.config, self.store)
        # Recreate the exact v2 boundary while preserving real v1 domain/event payloads.
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE run_reports; DROP TABLE combined_check_results; "
            "DROP TABLE run_validations; "
            "DROP TABLE integration_steps; DROP TABLE integrations; DROP TABLE change_bundles; "
            "DROP TABLE handoff_deliveries; DROP TABLE handoff_snapshots; "
            "DROP TABLE handoff_failures; DROP TABLE coordinator_requests; "
            "DROP TABLE coordinator_work; DROP TABLE dispatch_reservations; "
            "DROP TABLE task_gates; DROP TABLE coordinators; "
            "DROP TABLE submitted_tasks; DROP TABLE run_submissions; "
            "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DELETE FROM schema_migrations WHERE version>=3; PRAGMA user_version=2;"
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
        )
        with Database(self.config.state_dir, read_only=True) as database:
            self.assertEqual(database.connection.execute("PRAGMA user_version").fetchone()[0], 2)
            self.assertEqual(Store(database).tasks.get(prepared.task.id), prepared.task)
            self.assertTrue(Store(database).events.list(prepared.run.id))
            self.assertTrue(inspect_run(Store(database), prepared.run.id)["attempts"])
        with Database(self.config.state_dir) as database:
            self.assertEqual(
                database.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertEqual(Store(database).tasks.get(prepared.task.id), prepared.task)
            self.assertEqual(database.connection.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_failed_forward_migration_rolls_back_without_altering_phase2(self) -> None:
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE run_reports; DROP TABLE combined_check_results; "
            "DROP TABLE run_validations; "
            "DROP TABLE integration_steps; DROP TABLE integrations; DROP TABLE change_bundles; "
            "DROP TABLE handoff_deliveries; DROP TABLE handoff_snapshots; "
            "DROP TABLE handoff_failures; DROP TABLE coordinator_requests; "
            "DROP TABLE coordinator_work; DROP TABLE dispatch_reservations; "
            "DROP TABLE task_gates; DROP TABLE coordinators; "
            "DROP TABLE submitted_tasks; DROP TABLE run_submissions; "
            "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DELETE FROM schema_migrations WHERE version>=3; PRAGMA user_version=2;"
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
        )
        resource = files("ai_orchestrator.storage").joinpath("migrations/003_graph_admission.sql")
        with patch("ai_orchestrator.storage.database.files") as mocked:
            mocked.return_value.joinpath.return_value.read_text.return_value = (
                resource.read_text() + "\nINVALID SQL;\n"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 2)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT name FROM sqlite_master WHERE name='run_submissions'"
            ).fetchone()
        )

    def test_file_bounds_duplicates_and_unknown_versions(self) -> None:
        path = self.root / "graph.json"
        for raw in (
            b'{"schema_version":2,"schema_version":1}',
            b" " * (MAX_SPEC_BYTES + 1),
            b"[]",
            b"\xff",
            b"{",
        ):
            path.write_bytes(raw)
            with self.assertRaises(SpecificationError):
                RunSpec.load(path)

    def test_competing_admissions_share_one_identity_and_atomic_result(self) -> None:
        import threading
        from concurrent.futures import ThreadPoolExecutor

        from ai_orchestrator.orchestration.workspaces import inspect_repository

        spec = self.parse()
        identity = uuid4()
        barrier = threading.Barrier(2)

        def inspect(*args: Any) -> Any:
            snapshot = inspect_repository(*args)
            barrier.wait(timeout=10)
            return snapshot

        def submit() -> AdmittedSubmission:
            with Database(self.config.state_dir) as database:
                return admit_submission(spec, self.config, Store(database), request_id=identity)

        with (
            patch(
                "ai_orchestrator.orchestration.submission.inspect_repository", side_effect=inspect
            ),
            ThreadPoolExecutor(max_workers=2) as workers,
        ):
            first, second = workers.submit(submit), workers.submit(submit)
            self.assertEqual(first.result(timeout=15), second.result(timeout=15))
        self.assertEqual(self.db.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 1)
        self.assertEqual(self.db.connection.execute("SELECT count(*) FROM tasks").fetchone()[0], 2)
        self.assertEqual(self.db.connection.execute("PRAGMA foreign_key_check").fetchall(), [])

    def test_legacy_graph_cannot_diverge_from_its_fingerprint(self) -> None:
        spec = RunSpec.from_mapping(self.spec.to_mapping(), base_dir=self.root)
        with self.assertRaises(SpecificationError):
            replace(spec, goal="unfingerprinted change")

    def test_unfinished_start_identity_is_not_replaced(self) -> None:
        identity = uuid4()
        spec = self.parse()
        self.db.connection.execute(
            "INSERT INTO start_requests(id,digest) VALUES (?,?)",
            (str(identity), spec.fingerprint()),
        )
        for request_id in (identity, uuid4()):
            with self.assertRaises(SpecificationError):
                self.admit(spec, request_id)
        self.assertEqual(self.db.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 0)
        self.assertFalse((self.config.state_dir / "runs").exists())

    def test_legacy_graph_retains_original_artifact_and_path_rules(self) -> None:
        legacy = replace(self.spec, artifact_paths=tuple(f"out{i}" for i in range(65)))
        graph = RunSpec.from_mapping(legacy.to_mapping(), base_dir=self.root)
        self.assertEqual(graph.fingerprint(), legacy.fingerprint())
        legacy = replace(self.spec, artifact_paths=(".ai-orchestrator-inputs/old-output",))
        graph = RunSpec.from_mapping(legacy.to_mapping(), base_dir=self.root)
        self.assertEqual(graph.fingerprint(), legacy.fingerprint())
