"""Single-task parsing and isolated setup in disposable repositories; no AI sessions."""

import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from ai_orchestrator.adapters.codex_profile import TESTED_VERSION, CodexRequirements
from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain.models import ContainerSettings, Support, UnsupportedCapability
from ai_orchestrator.domain.states import AttemptState, ProcessState, SubmissionState, TaskState
from ai_orchestrator.orchestration.review import capture_changes
from ai_orchestrator.orchestration.submission import (
    FINAL_MESSAGE,
    MAX_SPEC_BYTES,
    CheckSpec,
    LimitOverrides,
    SpecificationError,
    TaskSpec,
    prepare_submission,
)
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git, write_private_json
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store


class SpecificationTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.mapping: dict[str, object] = {
            "schema_version": 1,
            "repository": "repo",
            "base_revision": "HEAD",
            "brief": "Write café to result.txt",
            "artifact_paths": ["result.txt"],
            "client_profile": "codex",
            "checks": [{"name": "unit", "argv": ["python", "-m", "unittest"]}],
        }

    def test_round_trip_and_relative_specification_paths(self) -> None:
        mapping = self.mapping | {
            "limits": {"active_seconds_per_task": 90, "transcript_bytes_per_session": 0},
            "requirements": {"forced_cleanup": False},
            "checks": [
                {
                    "name": "literal",
                    "argv": ["program", "", "$(literal)", "a;b"],
                    "cwd": "tests",
                    "timeout_seconds": 5,
                    "expected_exit_code": 1,
                }
            ],
        }
        path = self.root / "task.json"
        path.write_text(json.dumps(mapping))
        spec = TaskSpec.load(path)
        self.assertEqual(spec.repository, self.root / "repo")
        self.assertEqual(spec.checks[0].argv, ("program", "", "$(literal)", "a;b"))
        self.assertEqual(spec.limits.transcript_bytes_per_session, 0)
        self.assertEqual(TaskSpec.from_mapping(spec.to_mapping(), base_dir=self.root), spec)

    def test_missing_unknown_or_malformed_specification_fields(self) -> None:
        changes: tuple[dict[str, object], ...] = (
            {"schema_version": 2},
            {"schema_version": True},
            {"base_revision": "--all"},
            {"brief": ""},
            {"artifact_paths": []},
            {"artifact_paths": ["a", "a"]},
            {"artifact_paths": "result.txt"},
            {"repository": None},
            {"api_key": "secret"},
            {"requirements": {"forced_cleanup": "false"}},
            {"requirements": {"needs_write": False}},
            {"requirements": {"unknown": True}},
            {"limits": {"max_sessions": 20}},
            {"limits": {"active_seconds_per_task": 0}},
            {"limits": {"transcript_bytes_per_session": -1}},
            {"limits": {"active_seconds_per_task": None}},
            {"limits": {"active_seconds_per_task": float("nan")}},
        )
        for changeset in changes:
            with self.subTest(changes=changeset), self.assertRaises(SpecificationError):
                TaskSpec.from_mapping(self.mapping | changeset, base_dir=self.root)
        for field in ("schema_version", "repository", "brief", "client_profile", "base_revision"):
            value = dict(self.mapping)
            del value[field]
            with self.subTest(missing=field), self.assertRaises(SpecificationError):
                TaskSpec.from_mapping(value, base_dir=self.root)

    def test_artifact_and_check_paths_are_bounded_and_reserve_internal_files(self) -> None:
        for reference in (
            "../result.txt",
            "/tmp/result.txt",
            "a/../b",
            "a//b",
            ".git/config",
            "a/.GIT/config",
            ".ai-orchestrator/state.sqlite3",
            FINAL_MESSAGE,
        ):
            with self.subTest(reference=reference), self.assertRaises(SpecificationError):
                TaskSpec.from_mapping(
                    self.mapping | {"artifact_paths": [reference]}, base_dir=self.root
                )
        for check in (
            {"name": "unit", "argv": "python -m unittest"},
            {"name": "unit", "argv": []},
            {"name": "unit", "argv": ["--flag"]},
            {"name": "unit", "argv": ["program"], "cwd": "../outside"},
            {"name": "unit", "argv": ["program"], "timeout_seconds": 0},
            {"name": "unit", "argv": ["program"], "timeout_seconds": True},
            {"name": "unit", "argv": ["program"], "expected_exit_code": 256},
            {"name": "unit", "argv": ["program"], "expected_exit_code": False},
            {"name": "unit", "argv": ["program"], "command": "other"},
        ):
            with self.subTest(check=check), self.assertRaises(SpecificationError):
                TaskSpec.from_mapping(self.mapping | {"checks": [check]}, base_dir=self.root)
        repeated = [{"name": "unit", "argv": ["one"]}, {"name": "unit", "argv": ["two"]}]
        with self.assertRaises(SpecificationError):
            TaskSpec.from_mapping(self.mapping | {"checks": repeated}, base_dir=self.root)

    def test_duplicate_json_fields_encoding_and_size_are_rejected(self) -> None:
        source = self.root / "task.json"
        for raw in (
            b'{"schema_version":1,"schema_version":1}',
            b"\xff",
            b"{broken",
            json.dumps(self.mapping).encode("utf-16"),
            b" " * (MAX_SPEC_BYTES + 1),
        ):
            source.write_bytes(raw)
            with self.subTest(size=len(raw)), self.assertRaises(SpecificationError):
                TaskSpec.load(source)

    def test_direct_dataclasses_validate_external_values(self) -> None:
        with self.assertRaises(SpecificationError):
            CheckSpec("unit", ())
        with self.assertRaises(SpecificationError):
            LimitOverrides(active_seconds_per_task=0)
        spec = TaskSpec.from_mapping(self.mapping, base_dir=self.root)
        self.assertTrue(spec.requirements.forced_cleanup)
        with self.assertRaises(SpecificationError):
            replace(spec, requirements=CodexRequirements(needs_write=False))

    def test_specification_files_reject_symlinks_and_fifos_without_blocking(self) -> None:
        original = self.root / "regular.json"
        original.write_text(json.dumps(self.mapping))
        link = self.root / "symlink.json"
        link.symlink_to(original)
        with self.assertRaises(OSError):
            TaskSpec.load(link)
        fifo = self.root / "fifo.json"
        os.mkfifo(fifo)
        with self.assertRaises(SpecificationError):
            TaskSpec.load(fifo)


class SubmissionTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.repo = self.root / "repo"
        self.repo.mkdir()
        git(self.repo, "init", "-q")
        git(self.repo, "config", "user.name", "Fixture")
        git(self.repo, "config", "user.email", "fixture@example.invalid")
        (self.repo / "tracked.txt").write_text("committed\n")
        (self.repo / "AGENTS.md").write_text("Committed workspace instructions\n")
        (self.repo / "tests").mkdir()
        (self.repo / "tests" / "AGENTS.md").write_text("Nested instructions\n")
        git(self.repo, "add", ".")
        git(self.repo, "commit", "-qm", "initial")
        self.commit = git(self.repo, "rev-parse", "HEAD").decode().strip()
        self.profile_id = uuid4()
        self.config = AppConfig.from_mapping(
            {
                "state_dir": str(self.root / "state"),
                "clients": [
                    {
                        "id": str(self.profile_id),
                        "name": "codex",
                        "executable": sys.executable,
                        "tested_versions": [TESTED_VERSION],
                        "sandbox": "workspace-write",
                        "capabilities": {
                            "completion": "supported",
                            "live_input": "unsupported",
                            "resume": "unsupported",
                            "usage": "supported",
                        },
                    }
                ],
            },
            base_dir=self.root,
        )
        self.db = Database(self.config.state_dir)
        self.addCleanup(self.db.close)
        self.store = Store(self.db)
        self.spec = TaskSpec(
            self.repo,
            "HEAD",
            "Write result.txt",
            ("result.txt",),
            "codex",
            (CheckSpec("unit", (sys.executable, "-m", "unittest"), "tests"),),
            requirements=CodexRequirements(needs_write=True, forced_cleanup=False),
        )

    def assert_no_execution_records(self) -> None:
        for table in (
            "runs",
            "tasks",
            "attempts",
            "workspaces",
            "sessions",
            "events",
            "client_profiles",
        ):
            self.assertEqual(
                self.db.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0], 0, table
            )

    def snapshot_source(self) -> tuple[bytes, bytes, bytes, bytes, bytes]:
        return (
            git(self.repo, "status", "--porcelain=v1", "-z", "--untracked-files=all"),
            git(self.repo, "symbolic-ref", "HEAD"),
            (self.repo / ".git" / "index").read_bytes(),
            git(self.repo, "diff", "--binary"),
            git(self.repo, "diff", "--cached", "--binary"),
        )

    def test_dirty_source_is_preserved_and_only_committed_inputs_are_used(self) -> None:
        (self.repo / "staged.txt").write_text("staged new file\n")
        git(self.repo, "add", "staged.txt")
        (self.repo / "tracked.txt").write_text("unstaged edit\n")
        (self.repo / "AGENTS.md").write_text("Dirty instructions are excluded\n")
        (self.repo / "untracked.txt").write_text("untracked\n")
        before = self.snapshot_source()
        prepared = prepare_submission(self.spec, self.config, self.store)
        self.assertEqual(self.snapshot_source(), before)
        self.assertEqual((self.repo / "untracked.txt").read_text(), "untracked\n")
        self.assertEqual((prepared.workspace.path / "tracked.txt").read_text(), "committed\n")
        self.assertEqual(
            (prepared.workspace.path / "AGENTS.md").read_text(),
            "Committed workspace instructions\n",
        )
        self.assertFalse((prepared.workspace.path / "staged.txt").exists())
        self.assertFalse((prepared.workspace.path / "untracked.txt").exists())
        self.assertEqual(prepared.workspace.base_commit, self.commit)
        self.assertTrue(prepared.warnings)
        self.assertIn("AGENTS.md", prepared.task.brief)
        self.assertIn("tests/AGENTS.md", prepared.task.brief)
        self.assertIn("Source uncommitted changes are excluded", prepared.task.brief)
        self.assertEqual(prepared.task.state, TaskState.READY)
        self.assertEqual(prepared.attempt.state, AttemptState.PENDING)
        self.assertEqual(prepared.attempt.submission, SubmissionState.NOT_SUBMITTED)
        self.assertEqual(prepared.session.state, ProcessState.CREATED)

    def test_records_and_specification_survive_reopen_with_matching_ownership(self) -> None:
        prepared = prepare_submission(
            replace(self.spec, limits=LimitOverrides(90, 2048)), self.config, self.store
        )
        self.assertEqual(prepared.workspace.path.stat().st_mode & 0o077, 0)
        for metadata in prepared.metadata.iterdir():
            self.assertEqual(metadata.stat().st_mode & 0o077, 0)
        with Database(self.db.state_dir) as reopened:
            store = Store(reopened)
            self.assertEqual(store.runs.get(prepared.run.id), prepared.run)
            self.assertEqual(store.tasks.get(prepared.task.id), prepared.task)
            self.assertEqual(
                store.attempts.get(prepared.attempt.owner.attempt_id), prepared.attempt
            )
            self.assertEqual(store.workspaces.get(prepared.workspace.id), prepared.workspace)
            self.assertEqual(store.sessions.get(prepared.session.id), prepared.session)
            self.assertEqual(store.profiles.get(prepared.profile.id), prepared.profile)
            self.assertEqual(
                TaskSpec.load(prepared.metadata / "spec.json").limits, LimitOverrides(90, 2048)
            )
            self.assertEqual(prepared.run.limits.active_seconds_per_task, 90)
            self.assertEqual(prepared.run.limits.transcript_bytes_per_session, 2048)
            self.assertEqual(prepared.run.limits.max_sessions, 2)
        self.assertEqual(
            json.loads((prepared.metadata / "setup.json").read_text())["status"], "prepared"
        )
        self.assertFalse(prepared.metadata.is_relative_to(prepared.workspace.path))

    def test_container_checkout_is_portable_without_source_config_or_shared_metadata(self) -> None:
        image = "sha256:" + "a" * 64
        config = replace(
            self.config,
            clients=(
                replace(
                    self.config.clients[0],
                    container=ContainerSettings(image, Path("/engine.sock"), nested_sandbox=True),
                ),
            ),
        )
        (self.repo / "tracked.txt").write_text("operator change\n")
        (self.repo / "untracked.txt").write_text("operator untracked\n")
        git(self.repo, "config", "credential.helper", "SOURCE_CONFIG_MUST_NOT_COPY")
        before = self.snapshot_source()
        with patch.dict(
            "ai_orchestrator.adapters.codex_linux.VERIFIED_LINUX_IMAGES",
            {image: TESTED_VERSION},
        ):
            prepared = prepare_submission(self.spec, config, self.store)
        root = prepared.workspace.path
        self.assertTrue((root / ".git").is_dir())
        self.assertFalse((root / ".git/objects/info/alternates").exists())
        self.assertNotIn("SOURCE_CONFIG_MUST_NOT_COPY", (root / ".git/config").read_text())
        self.assertEqual(git(root, "remote"), b"")
        self.assertEqual(git(root, "rev-parse", "HEAD").decode().strip(), self.commit)
        self.assertEqual((root / "tracked.txt").read_text(), "committed\n")
        self.assertFalse((root / "untracked.txt").exists())
        self.assertEqual(self.snapshot_source(), before)
        (root / "tracked.txt").write_text("worker change\n")
        review_directory = self.root / "review"
        review_directory.mkdir(mode=0o700)
        review = capture_changes(
            prepared.workspace,
            self.repo,
            review_directory,
            threading.Event(),
            time.monotonic() + 10,
            patch_limit=65536,
            file_limit=65536,
            count_limit=20,
            portable=True,
        )
        self.assertTrue(review["complete"], review)
        self.assertIn(b"worker change", (review_directory / "changes.patch").read_bytes())
        (root / "tracked.txt").write_text("committed\n")
        # Mounting at /workspace changes the absolute root. No host gitdir
        # reference may be required for ordinary Git operations after relocation.
        moved = self.root / "relocated"
        root.rename(moved)
        self.assertEqual(git(moved, "status", "--porcelain=v1"), b"")
        (moved / "tracked.txt").write_text("worker change\n")
        self.assertIn(b"worker change", git(moved, "diff", self.commit))
        self.assertEqual(self.snapshot_source(), before)
        moved.rename(root)
        # Replacing the metadata directory with another otherwise valid repo
        # cannot satisfy the controller's recorded directory identity.
        original = root / ".git-original"
        (root / ".git").rename(original)
        import shutil

        shutil.copytree(original, root / ".git")
        failed_directory = self.root / "failed-review"
        failed_directory.mkdir(mode=0o700)
        rejected = capture_changes(
            prepared.workspace,
            self.repo,
            failed_directory,
            threading.Event(),
            time.monotonic() + 10,
            patch_limit=65536,
            file_limit=65536,
            count_limit=20,
            portable=True,
        )
        self.assertFalse(rejected["complete"])

    def test_each_attempt_has_a_unique_branch_and_existing_profile_is_reused(self) -> None:
        first = prepare_submission(self.spec, self.config, self.store)
        second = prepare_submission(self.spec, self.config, self.store)
        self.assertNotEqual(first.workspace.branch, second.workspace.branch)
        self.assertNotEqual(first.workspace.path, second.workspace.path)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM client_profiles").fetchone()[0], 1
        )

    def test_explicit_old_base_and_git_environment_cannot_change_snapshot(self) -> None:
        (self.repo / "tracked.txt").write_text("later commit\n")
        git(self.repo, "add", "tracked.txt")
        git(self.repo, "commit", "-qm", "later")
        with patch.dict(
            os.environ,
            {
                "GIT_INDEX_FILE": str(self.root / "wrong-index"),
                "GIT_WORK_TREE": str(self.root),
                "GIT_DIR": str(self.root),
            },
        ):
            prepared = prepare_submission(
                replace(self.spec, base_revision=self.commit), self.config, self.store
            )
        self.assertEqual((prepared.workspace.path / "tracked.txt").read_text(), "committed\n")
        self.assertFalse((self.root / "wrong-index").exists())

    def test_checks_are_only_recorded_and_repository_hooks_are_not_executed(self) -> None:
        marker = self.root / "unexpected"
        hook = self.repo / ".git" / "hooks" / "post-checkout"
        hook.write_text(f"#!/bin/sh\ntouch '{marker}'\n")
        hook.chmod(0o700)
        spec = replace(
            self.spec,
            checks=(
                CheckSpec(
                    "do-not-run",
                    (
                        sys.executable,
                        "-c",
                        f"from pathlib import Path; Path({str(marker)!r}).touch()",
                    ),
                ),
            ),
        )
        prepare_submission(spec, self.config, self.store)
        self.assertFalse(marker.exists())

    def test_unsupported_requirements_fail_before_git_allocation(self) -> None:
        for requirements in (
            CodexRequirements(needs_write=True),
            replace(self.spec.requirements, live_input=True),
            replace(self.spec.requirements, resume=True),
            replace(self.spec.requirements, deny_network=True),
        ):
            with (
                self.subTest(requirements=requirements),
                patch("ai_orchestrator.orchestration.submission.inspect_repository") as inspect,
                self.assertRaises((UnsupportedCapability, ConfigurationError)),
            ):
                prepare_submission(
                    replace(self.spec, requirements=requirements), self.config, self.store
                )
            inspect.assert_not_called()
        self.assertFalse((self.db.state_dir / "runs").exists())
        self.assert_no_execution_records()

    def test_changed_profile_id_cannot_replace_historical_settings(self) -> None:
        prepared = prepare_submission(self.spec, self.config, self.store)
        settings = self.config.clients[0]
        changed = replace(
            settings, capabilities=replace(settings.capabilities, usage=Support.UNKNOWN)
        )
        with (
            patch("ai_orchestrator.orchestration.submission.inspect_repository") as inspect,
            self.assertRaises(ConfigurationError),
        ):
            prepare_submission(self.spec, replace(self.config, clients=(changed,)), self.store)
        inspect.assert_not_called()
        self.assertEqual(self.store.profiles.get(prepared.profile.id), prepared.profile)
        self.assertEqual(self.db.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 1)

    def test_invalid_revision_non_git_and_subdirectory_produce_no_workspaces(self) -> None:
        nongit = self.root / "notgit"
        nongit.mkdir()
        for spec in (
            replace(self.spec, base_revision="nonexistent"),
            replace(self.spec, repository=nongit),
            replace(self.spec, repository=self.repo / "tests"),
        ):
            with self.subTest(spec=spec), self.assertRaises(WorkspaceError):
                prepare_submission(spec, self.config, self.store)
        self.assertFalse((self.db.state_dir / "runs").exists())
        self.assert_no_execution_records()

    def test_partial_git_failure_records_failure_and_never_creates_runnable_attempt(self) -> None:
        real_git = git

        def failed_add(repository: Path, *arguments: str) -> bytes:
            if arguments[:2] == ("worktree", "add"):
                raise WorkspaceError("fixture setup failure")
            return real_git(repository, *arguments)

        with patch("ai_orchestrator.orchestration.workspaces.git", side_effect=failed_add):
            with self.assertRaises(WorkspaceError):
                prepare_submission(self.spec, self.config, self.store)
        self.assert_no_execution_records()
        journal = next(self.db.state_dir.glob("runs/*/attempts/*/metadata/setup.json"))
        self.assertEqual(json.loads(journal.read_text())["status"], "failed")
        self.assertFalse((journal.parent.parent / "workspace").exists())

    def test_persistence_failure_rolls_back_every_record_and_retains_nonempty_workspace(
        self,
    ) -> None:
        with patch.object(
            self.store.attempts, "create", side_effect=sqlite3.IntegrityError("fixture")
        ):
            with self.assertRaises(sqlite3.IntegrityError):
                prepare_submission(self.spec, self.config, self.store)
        self.assert_no_execution_records()
        journal = next(self.db.state_dir.glob("runs/*/attempts/*/metadata/setup.json"))
        self.assertEqual(json.loads(journal.read_text())["status"], "failed")
        self.assertEqual(
            (journal.parent.parent / "workspace" / "tracked.txt").read_text(), "committed\n"
        )

    def test_metadata_write_failure_does_not_persist_a_runnable_attempt(self) -> None:
        def fail_spec(path: Path, value: object) -> None:
            if path.name == "spec.json":
                raise OSError("fixture disk failure")
            write_private_json(path, value)

        with patch(
            "ai_orchestrator.orchestration.submission.write_private_json", side_effect=fail_spec
        ):
            with self.assertRaises(OSError):
                prepare_submission(self.spec, self.config, self.store)
        self.assert_no_execution_records()
        journal = next(self.db.state_dir.glob("runs/*/attempts/*/metadata/setup.json"))
        self.assertEqual(json.loads(journal.read_text())["status"], "failed")

    def test_missing_check_directory_and_reserved_final_file_fail_preparation(self) -> None:
        with self.assertRaises(SpecificationError):
            prepare_submission(
                replace(self.spec, checks=(CheckSpec("unit", ("program",), "missing-directory"),)),
                self.config,
                self.store,
            )
        (self.repo / FINAL_MESSAGE).write_text("already exists")
        git(self.repo, "add", FINAL_MESSAGE)
        git(self.repo, "commit", "-qm", "reserved fixture")
        with self.assertRaises(SpecificationError):
            prepare_submission(self.spec, self.config, self.store)
        self.assert_no_execution_records()

    def test_symlink_artifacts_and_check_directories_cannot_escape_workspace(self) -> None:
        (self.repo / "escape").symlink_to(self.root, target_is_directory=True)
        git(self.repo, "add", "escape")
        git(self.repo, "commit", "-qm", "symlink fixture")
        for spec in (
            replace(self.spec, artifact_paths=("escape/output.txt",)),
            replace(self.spec, checks=(CheckSpec("unit", ("program",), "escape"),)),
        ):
            with self.subTest(spec=spec), self.assertRaises(ValueError):
                prepare_submission(spec, self.config, self.store)
        self.assert_no_execution_records()

    def test_oversized_composed_prompt_retains_evidence_without_records(self) -> None:
        with self.assertRaises(SpecificationError):
            prepare_submission(replace(self.spec, brief="a" * 32768), self.config, self.store)
        self.assert_no_execution_records()

    def test_preparation_rejects_outer_transactions_and_mismatched_state(self) -> None:
        with self.db.transaction(), self.assertRaises(SpecificationError):
            prepare_submission(self.spec, self.config, self.store)
        with self.assertRaises(ConfigurationError):
            prepare_submission(
                self.spec, replace(self.config, state_dir=self.root / "other"), self.store
            )
        self.assertFalse((self.db.state_dir / "runs").exists())
