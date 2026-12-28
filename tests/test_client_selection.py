"""Routing through admission/dispatch with registered evidence, without AI tasks."""

import asyncio
import copy
import json
import sqlite3
import sys
import unittest
from dataclasses import replace
from datetime import UTC, datetime
from importlib.resources import files
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID, uuid4

import test_graph_submission
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.models import ContainerSettings, CredentialLayout, Support
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.orchestration.backend import PtyExecutionBackend
from ai_orchestrator.orchestration.coordinator import Coordinator
from ai_orchestrator.orchestration.submission import (
    RunSpec,
    SpecificationError,
    TaskSpec,
    admit_submission,
    prepare_submission,
)
from ai_orchestrator.storage.database import SCHEMA_VERSION, Database
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.repositories import Store


class SelectionTests(unittest.TestCase):
    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    spec: TaskSpec
    commit: str
    setUp = test_graph_submission.GraphTests.setUp

    def mapping(self) -> dict[str, Any]:
        return test_graph_submission.GraphTests.mapping(
            cast(test_graph_submission.GraphTests, self)
        )

    def assert_empty(self) -> None:
        test_graph_submission.GraphTests.assert_empty(cast(test_graph_submission.GraphTests, self))

    def routed(self) -> dict[str, Any]:
        mapping = self.mapping()
        mapping["schema_version"] = 3
        del mapping["client_profile"]
        mapping["client_candidates"] = ["alternate", "codex"]
        alternate = replace(self.config.clients[0], id=uuid4(), name="alternate")
        self.config = replace(self.config, clients=(*self.config.clients, alternate))
        return mapping

    def admit(self, mapping: dict[str, Any], identity: UUID | None = None) -> Any:
        with patch("ai_orchestrator.adapters.selection.verify_version"):
            return admit_submission(
                RunSpec.from_mapping(mapping, base_dir=self.root),
                self.config,
                self.store,
                request_id=identity or uuid4(),
            )

    def evidence(self) -> list[dict[str, Any]]:
        return [
            json.loads(row[0])
            for row in self.db.connection.execute(
                "SELECT s.evidence FROM client_selections s JOIN submitted_tasks t "
                "ON t.task_id=s.task_id ORDER BY t.position"
            )
        ]

    def test_order_roundtrip_and_durable_evidence(self) -> None:
        mapping = self.routed()
        spec = RunSpec.from_mapping(mapping, base_dir=self.root)
        self.assertEqual(spec, RunSpec.from_mapping(spec.to_mapping(), base_dir=self.root))
        admitted = self.admit(mapping)
        for evidence in self.evidence():
            self.assertEqual(evidence["candidate_order"], ["alternate", "codex"])
            self.assertEqual(evidence["eligible_candidates"], ["alternate", "codex"])
            self.assertEqual(evidence["selected_profile"], "alternate")
            self.assertEqual(evidence["reason"], "first_eligible_in_configured_order")
            self.assertEqual(evidence["adapter_kind"], "codex")
            self.assertEqual(evidence["requirements"]["forced_cleanup"], False)
            self.assertEqual(
                evidence["verified_capabilities"]["containment"]["forced_cleanup"], "unknown"
            )
        with Database(self.config.state_dir, read_only=True) as db:
            with patch("ai_orchestrator.config.shutil.which", side_effect=AssertionError):
                selection_records = inspect_run(Store(db), admitted.run.id)["client_selections"]
                assert isinstance(selection_records, list)
                self.assertEqual(len(selection_records), 2)
        self.assertFalse((self.config.state_dir / "runs").exists())

    def test_no_allowlist_uses_configuration_order(self) -> None:
        mapping = self.routed()
        del mapping["client_candidates"]
        self.admit(mapping)
        self.assertEqual(self.evidence()[0]["selected_profile"], "codex")

    def test_explicit_pin_does_not_fallback(self) -> None:
        mapping = self.routed()
        inherited = copy.deepcopy(mapping)
        inherited["client_profile"] = "codex"
        inherited["tasks"][0]["client_candidates"] = ["alternate"]
        parsed = RunSpec.from_mapping(inherited, base_dir=self.root)
        self.assertEqual(parsed.tasks[0].execution.client_profile, "")
        self.assertEqual(parsed.tasks[1].execution.client_profile, "codex")
        self.assertEqual(parsed, RunSpec.from_mapping(parsed.to_mapping(), base_dir=self.root))
        mapping["tasks"][0]["client_profile"] = "codex"
        self.admit(mapping)
        self.assertEqual(self.evidence()[0]["selected_profile"], "codex")
        self.assertEqual(self.evidence()[0]["reason"], "explicit_profile")
        self.assertEqual(self.evidence()[1]["selected_profile"], "alternate")

    def test_skip_missing_executable_unknown_capability_and_policy_mismatch(self) -> None:
        for change in (
            {"executable": str(self.root / "missing-client")},
            {
                "capabilities": replace(
                    self.config.clients[0].capabilities, completion=Support.UNKNOWN
                )
            },
            {"arguments": ("--unsafe",)},
            {"tested_versions": ("unregistered-build",)},
            {"capabilities": replace(self.config.clients[0].capabilities, usage=Support.UNKNOWN)},
        ):
            with self.subTest(change=change):
                # Exercise selection without allocating a second admitted run.
                mapping = self.mapping() | {
                    "schema_version": 3,
                    "client_profile": "",
                    "client_candidates": ["alternate", "codex"],
                }
                mapping["requirements"]["usage"] = True
                alternate = replace(self.config.clients[0], id=uuid4(), name="alternate", **change)
                config = replace(self.config, clients=(*self.config.clients, alternate))
                from ai_orchestrator.adapters.selection import select_profile

                spec = RunSpec.from_mapping(mapping, base_dir=self.root)
                selection = select_profile(
                    config, "", ("alternate", "codex"), spec.tasks[0].execution.requirements
                )
                self.assertEqual(selection.eligible, ("codex",))

    def test_no_eligible_and_missing_profile_reject_before_workspace_or_repository(self) -> None:
        mapping = self.routed()
        cases = [mapping | {"client_candidates": ["missing", "codex"]}]
        for name in (
            "live_input",
            "resume",
            "forced_cleanup",
            "deny_network",
            "repository_only_reads",
        ):
            case = copy.deepcopy(mapping)
            case["requirements"][name] = True
            cases.append(case)
        for case in cases:
            with patch("ai_orchestrator.orchestration.submission.inspect_repository") as inspect:
                with self.assertRaises(ValueError):
                    self.admit(case)
            inspect.assert_not_called()
            self.assert_empty()
        pinned = copy.deepcopy(mapping)
        pinned["client_profile"] = "alternate"
        pinned["requirements"]["live_input"] = True
        with self.assertRaises(ValueError):
            self.admit(pinned)
        self.assert_empty()

    def test_old_versions_reject_new_fields_and_new_version_validates_types(self) -> None:
        mapping = self.routed()
        cases = [
            mapping | {"schema_version": 2},
            self.spec.to_mapping() | {"client_candidates": ["codex"]},
        ]
        old_usage = self.mapping()
        old_usage["requirements"]["usage"] = False
        cases.append(old_usage)
        value: object
        for value in (None, "codex", ["codex", "codex"], [""], [True], ["codex"] * 65):
            cases.append(mapping | {"client_candidates": value})
        for value in (None, False, 0):
            cases.append(mapping | {"client_profile": value})
        for case in cases:
            with self.subTest(case=case), self.assertRaises(SpecificationError):
                RunSpec.from_mapping(case, base_dir=self.root)

    def test_dedup_does_not_reroute_or_require_runtime(self) -> None:
        mapping = self.routed()
        identity = uuid4()
        admitted = self.admit(mapping, identity)
        evidence = self.evidence()
        with patch(
            "ai_orchestrator.orchestration.submission.select_profile", side_effect=AssertionError
        ):
            self.assertEqual(self.admit(mapping, identity), admitted)
        changed = copy.deepcopy(mapping)
        changed["client_candidates"].reverse()
        with self.assertRaises(SpecificationError):
            self.admit(changed, identity)
        changed = copy.deepcopy(mapping)
        changed["tasks"][0]["client_candidates"] = ["codex"]
        with self.assertRaises(SpecificationError):
            self.admit(changed, identity)
        self.assertEqual(self.evidence(), evidence)

    def test_selection_insert_failure_rolls_back_all_admission(self) -> None:
        mapping = self.routed()
        self.db.connection.execute(
            "CREATE TRIGGER fail_selection BEFORE INSERT ON client_selections "
            "BEGIN SELECT RAISE(ABORT,'fixture'); END"
        )
        with self.assertRaises(sqlite3.IntegrityError):
            self.admit(mapping)
        self.assert_empty()
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM client_selections").fetchone()[0], 0
        )

    def test_dispatch_cannot_change_selected_profile_or_replace_missing_executable(self) -> None:
        mapping = self.routed()
        admitted = self.admit(mapping)
        spec = RunSpec.from_mapping(mapping, base_dir=self.root)
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=datetime.now(UTC))
        dispatch = coordinator.reserve_ready(at=datetime.now(UTC))[0]
        # Producer has position 1, despite being first to become runnable.
        execution = spec.tasks[1].execution
        for change in (
            {"id": uuid4()},
            {"tested_versions": ("changed-version",)},
            {"executable": str(self.root / "gone")},
        ):
            configured = replace(
                self.config,
                clients=(self.config.clients[0], replace(self.config.clients[1], **change)),
            )
            with (
                self.assertRaises(ValueError),
                patch("ai_orchestrator.orchestration.submission.create_workspace") as allocate,
            ):
                prepare_submission(execution, configured, self.store, dispatch=dispatch)
            allocate.assert_not_called()
        self.assertFalse((self.config.state_dir / "runs").exists())

    def test_pinned_dispatch_requires_version3_selection_record(self) -> None:
        mapping = self.routed()
        mapping["client_profile"] = "codex"
        admitted = self.admit(mapping)
        spec = RunSpec.from_mapping(mapping, base_dir=self.root)
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=datetime.now(UTC))
        dispatch = coordinator.reserve_ready(at=datetime.now(UTC))[0]
        self.db.connection.execute(
            "DELETE FROM client_selections WHERE task_id=?", (str(dispatch.task_id),)
        )
        with patch("ai_orchestrator.orchestration.submission.create_workspace") as allocate:
            with self.assertRaisesRegex(SpecificationError, "durable client selection"):
                prepare_submission(
                    spec.tasks[1].execution, self.config, self.store, dispatch=dispatch
                )
        allocate.assert_not_called()

    def test_registered_boundary_support_is_separate_from_client_declarations(self) -> None:
        from ai_orchestrator.adapters.claude_profile import (
            OBSERVED_CAPABILITIES,
            TESTED_VERSION,
            VERIFIED_LINUX_IMAGES,
        )

        mapping = self.routed()
        claude = replace(
            self.config.clients[0],
            id=uuid4(),
            name="claude",
            adapter_kind="claude",
            tested_versions=(TESTED_VERSION,),
            capabilities=OBSERVED_CAPABILITIES,
            container=ContainerSettings(
                next(iter(VERIFIED_LINUX_IMAGES)),
                self.root / "engine.sock",
                "/usr/local/bin/claude",
                "fixture-login",
                credential_layout=CredentialLayout.CLAUDE,
            ),
        )
        self.config = replace(self.config, clients=(*self.config.clients, claude))
        mapping["client_candidates"] = ["codex", "claude"]
        mapping["requirements"] = {"usage": True}  # Default cleanup is required.
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch("subprocess.run", side_effect=AssertionError("no guest before dispatch")),
        ):
            self.admit(mapping)
        evidence = self.evidence()[0]
        self.assertEqual(evidence["eligible_candidates"], ["claude"])
        self.assertEqual(evidence["declared_capabilities"]["forced_cleanup"], "unknown")
        self.assertEqual(evidence["verified_capabilities"]["protocol"]["forced_cleanup"], "unknown")
        self.assertEqual(
            evidence["verified_capabilities"]["containment"]["forced_cleanup"], "supported"
        )

    def test_runtime_version_drift_fails_selected_attempt_without_fallback(self) -> None:
        from ai_orchestrator.adapters.codex_profile import TESTED_VERSION

        mapping = self.routed()
        program = self.root / "client"
        marker = self.root / "unexpected-client-task"
        source = (
            f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
            f"if sys.argv[1:] == ['--version']: print({TESTED_VERSION!r})\n"
            f"else: Path({str(marker)!r}).touch()\n"
        )
        program.write_text(source)
        program.chmod(0o700)
        self.config = replace(
            self.config,
            clients=tuple(
                replace(client, executable=str(program)) for client in self.config.clients
            ),
        )
        spec = RunSpec.from_mapping(mapping, base_dir=self.root)
        admitted = admit_submission(spec, self.config, self.store, request_id=uuid4())
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=datetime.now(UTC))
        dispatch = coordinator.reserve_ready(at=datetime.now(UTC))[0]
        prepared = prepare_submission(
            spec.tasks[1].execution, self.config, self.store, dispatch=dispatch
        )
        coordinator.prepared(dispatch.id, at=datetime.now(UTC))
        program.write_text(source.replace(TESTED_VERSION, "changed-build"))

        async def run() -> None:
            backend = PtyExecutionBackend(self.store)
            try:
                handle = await backend.start(
                    ExecutionRequest(
                        prepared.task,
                        prepared.attempt,
                        prepared.workspace,
                        prepared.session,
                        prepared.profile,
                        prepared.profile.tested_versions[0],
                        dispatch_id=dispatch.id,
                    ),
                    coordinator_owner=coordinator.owner_id,
                )
                result = await asyncio.wait_for(handle.collect_result(), 10)
                assert result.failure is not None
                self.assertEqual(result.failure.code, "preflight_rejected")
                self.assertTrue(handle.cleanup_confirmed)
            finally:
                await backend.aclose()

        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
        ):
            asyncio.run(run())
        self.assertFalse(marker.exists())
        self.assertEqual(self.evidence()[0]["selected_profile"], "alternate")
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 1
        )

    def downgrade_to_seven(self) -> None:
        # Keep populated submissions/tasks while restoring the exact old parent DDL.
        ddl = (
            files("ai_orchestrator.storage")
            .joinpath("migrations/003_graph_admission.sql")
            .read_text()
            .split("CREATE TABLE submitted_tasks")[0]
        )
        ddl = ddl.replace("run_submissions", "run_submissions_old")
        self.db.connection.execute("PRAGMA foreign_keys=OFF")
        self.db.connection.executescript(
            PLANNING_DOWNGRADE
            + "BEGIN; DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
            + ddl
            + "INSERT INTO run_submissions_old SELECT * FROM run_submissions; "
            "DROP TABLE run_submissions; "
            "ALTER TABLE run_submissions_old RENAME TO run_submissions; "
            "DELETE FROM schema_migrations WHERE version>=8; PRAGMA user_version=7; COMMIT;"
        )

        self.db.connection.execute("PRAGMA foreign_keys=ON")

    def test_populated_v7_migration_and_failure_rollback(self) -> None:
        # v7 can only contain v1/v2 specifications.
        admitted = self.admit(self.mapping())
        self.downgrade_to_seven()
        migration = (
            files("ai_orchestrator.storage")
            .joinpath("migrations/008_client_selection.sql")
            .read_text()
        )
        with patch("ai_orchestrator.storage.database.files") as resource:
            resource.return_value.joinpath.return_value.read_text.return_value = (
                migration + "\nINVALID SQL;\n"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 7)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM run_submissions").fetchone()[0], 1
        )
        with Database(self.config.state_dir, read_only=True) as db:
            self.assertEqual(Store(db).tasks.get(admitted.tasks[0].id), admitted.tasks[0])
        with Database(self.config.state_dir) as db:
            self.assertEqual(
                db.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertEqual(db.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
            self.assertEqual(db.connection.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            with self.assertRaises(sqlite3.IntegrityError):
                db.connection.execute("INSERT INTO client_selections VALUES ('missing',1,'{}')")
            self.assertEqual(Store(db).tasks.get(admitted.tasks[0].id), admitted.tasks[0])
