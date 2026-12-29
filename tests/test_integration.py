"""Disposable Git integration, complete bundle capture, and interruption evidence."""

import json
import os
import threading
import time
import unittest
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import test_submission
from fixtures.schema import PLANNING_DOWNGRADE

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import CleanupObserved, EventScope, EventSource, Observation
from ai_orchestrator.domain.models import Artifact, AttemptResult
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    SubmissionState,
)
from ai_orchestrator.orchestration.bundles import digest
from ai_orchestrator.orchestration.coordinator import Coordinator, Dispatch, OwnershipError
from ai_orchestrator.orchestration.integration import Integration
from ai_orchestrator.orchestration.review import capture_changes
from ai_orchestrator.orchestration.submission import (
    FINAL_MESSAGE,
    RunSpec,
    TaskSpec,
    admit_submission,
    prepare_submission,
)
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store


class IntegrationFixture(unittest.TestCase):
    root: Path
    repo: Path
    config: AppConfig
    db: Database
    store: Store
    spec: TaskSpec
    commit: str
    setUp = test_submission.SubmissionTests.setUp

    def snapshot_source(self) -> tuple[bytes, bytes, bytes, bytes, bytes]:
        return (
            git(self.repo, "status", "--porcelain=v1", "-z", "--untracked-files=all"),
            git(self.repo, "symbolic-ref", "HEAD"),
            (self.repo / ".git" / "index").read_bytes(),
            git(self.repo, "diff", "--binary"),
            git(self.repo, "diff", "--cached", "--binary"),
        )

    def graph(
        self, count: int = 2, checks: list[dict[str, object]] | None = None
    ) -> tuple[Coordinator, tuple[Dispatch, ...]]:
        spec = RunSpec.from_mapping(
            {
                "schema_version": 2,
                "goal": "Integrate edits",
                "combined_checks": checks or [],
                "repository": str(self.repo),
                "base_revision": self.commit,
                "client_profile": "codex",
                "requirements": {"forced_cleanup": False},
                "tasks": [
                    {"key": f"t{i}", "brief": "Edit source", "artifact_paths": ["result.txt"]}
                    for i in range(count)
                ],
                "limits": {"max_sessions": count},
            },
            base_dir=self.root,
        )
        admitted = admit_submission(spec, self.config, self.store, request_id=uuid4())
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=datetime.now(UTC), preparation_limit=count)
        return coordinator, coordinator.reserve_ready(at=datetime.now(UTC))

    def accept(
        self,
        coordinator: Coordinator,
        dispatch: Dispatch,
        changes: dict[str, bytes | None],
        *,
        mode: str | None = None,
        worker_commit: bool = False,
    ) -> Path:
        execution = TaskSpec(
            self.repo,
            self.commit,
            "Edit source",
            ("result.txt",),
            "codex",
            requirements=self.spec.requirements,
        )
        with patch("ai_orchestrator.orchestration.submission.validate_profile"):
            prepared = prepare_submission(execution, self.config, self.store, dispatch=dispatch)
        root = prepared.workspace.path
        for reference, data in changes.items():
            target = root / reference
            if data is None:
                target.unlink()
            else:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(data)
        (root / "result.txt").write_text("accepted\n")
        if mode:
            (root / mode).chmod(0o755)
        if worker_commit:
            git(root, "add", "--all")
            git(
                root,
                "-c",
                "user.name=Worker",
                "-c",
                "user.email=worker@localhost",
                "commit",
                "--quiet",
                "-m",
                "worker edit",
            )
        directory = self.db.paths.directory(f"test-bundles/{dispatch.attempt_id}")
        review = capture_changes(
            prepared.workspace,
            self.repo,
            directory,
            threading.Event(),
            time.monotonic() + 30,
            patch_limit=8 * 1024 * 1024,
            file_limit=16 * 1024 * 1024,
            count_limit=4096,
            complete_bundle=True,
        )
        self.assertTrue(review["complete"], review)
        path = directory / "bundle.json"
        self.db.connection.execute(
            "INSERT INTO change_bundles VALUES (?,?,?,?,?)",
            (
                str(dispatch.attempt_id),
                str(dispatch.run_id),
                path.relative_to(self.db.paths.root).as_posix(),
                digest(path.read_bytes()),
                self.commit,
            ),
        )
        coordinator.prepared(dispatch.id, at=datetime.now(UTC))
        attempt = prepared.attempt
        for state in (AttemptState.STARTING, AttemptState.RUNNING):
            current = attempt.transition(state)
            self.store.attempts.update(attempt, current, at=datetime.now(UTC))
            attempt = current
        artifact = Artifact(uuid4(), attempt.owner, "result.txt", True)
        self.store.artifacts.add(artifact, at=datetime.now(UTC))
        starting = prepared.session.transition(ProcessState.STARTING)
        self.store.sessions.update(prepared.session, starting, at=datetime.now(UTC))
        exited = starting.transition(ProcessState.EXITED, exit_code=0)
        self.store.sessions.update(starting, exited, at=datetime.now(UTC))
        accepted = attempt.accept_result(
            AttemptResult(
                attempt.owner,
                SubmissionState.SUBMITTED,
                CompletionState.CONFIRMED,
                ProcessState.EXITED,
                0,
                artifacts=(artifact,),
            )
        )
        self.store.attempts.update(attempt, accepted, at=datetime.now(UTC))
        self.store.tasks.accept(prepared.task, dispatch.attempt_id, at=datetime.now(UTC))
        self.store.events.append(
            Observation(
                EventScope.for_attempt(attempt.owner, prepared.session.id),
                CleanupObserved(True, True, True),
                datetime.now(UTC),
                EventSource.ENGINE,
            )
        )
        coordinator.finish(dispatch.id, cleanup_confirmed=True, at=datetime.now(UTC))
        return root

    def record(self) -> Any:
        return self.db.connection.execute("SELECT * FROM integrations").fetchone()

    def integrate(self, coordinator: Coordinator) -> Path:
        Integration(coordinator, threading.Event()).run()
        return Path(self.record()["workspace_path"])


class IntegrationTests(IntegrationFixture):
    def test_complete_changes_merge_serially_and_preserve_dirty_source(self) -> None:
        coordinator, dispatches = self.graph()
        # Completion/insertion order must not determine application order.
        self.accept(coordinator, dispatches[1], {"new.txt": b"second edit\n"})
        first = self.accept(
            coordinator,
            dispatches[0],
            {
                "tracked.txt": None,
                "binary.dat": b"\x00\xff\x01",
                "script": b"#!/bin/sh\ntrue\n",
                "ignored.txt": b"include ignored\n",
                ".gitignore": b"ignored.txt\n",
            },
            mode="script",
            worker_commit=True,
        )
        (first / "binary.dat").write_bytes(b"later worker modification")
        (self.repo / "tracked.txt").write_text("dirty source\n")
        (self.repo / "untracked.txt").write_text("preserve me\n")
        before = self.snapshot_source()
        root = self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "succeeded")
        self.assertEqual((root / "binary.dat").read_bytes(), b"\x00\xff\x01")
        self.assertEqual((root / "ignored.txt").read_text(), "include ignored\n")
        self.assertFalse((root / "tracked.txt").exists())
        self.assertTrue((root / "script").stat().st_mode & 0o111)
        self.assertEqual((root / "new.txt").read_text(), "second edit\n")
        self.assertEqual(self.snapshot_source(), before)
        steps = self.db.connection.execute(
            "SELECT * FROM integration_steps ORDER BY position"
        ).fetchall()
        self.assertEqual([r["attempt_id"] for r in steps], [str(d.attempt_id) for d in dispatches])
        self.assertEqual(steps[0]["previous_checkpoint"], self.commit)
        self.assertEqual(steps[1]["previous_checkpoint"], steps[0]["resulting_commit"])
        self.assertEqual(self.record()["checkpoint"], steps[1]["resulting_commit"])
        self.assertEqual(coordinator.inspect()[1].phase, "combined_checks")
        with self.assertRaises(OwnershipError):
            self.integrate(coordinator)

    def test_three_way_merges_nonoverlapping_edits_to_same_file(self) -> None:
        original = b"".join(f"line {i}\n".encode() for i in range(30))
        (self.repo / "tracked.txt").write_bytes(original)
        git(self.repo, "add", "tracked.txt")
        git(self.repo, "commit", "--quiet", "-m", "base")
        self.commit = git(self.repo, "rev-parse", "HEAD").decode().strip()
        coordinator, dispatches = self.graph()
        self.accept(
            coordinator, dispatches[0], {"tracked.txt": original.replace(b"line 0\n", b"first\n")}
        )
        self.accept(
            coordinator, dispatches[1], {"tracked.txt": original.replace(b"line 29\n", b"last\n")}
        )
        root = self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "succeeded")
        result = (root / "tracked.txt").read_bytes()
        self.assertTrue(result.startswith(b"first\n"))
        self.assertTrue(result.endswith(b"last\n"))

    def test_conflict_preserves_checkpoint_index_and_unapplied_inventory(self) -> None:
        coordinator, dispatches = self.graph(3)
        for i, dispatch in enumerate(dispatches):
            self.accept(coordinator, dispatch, {"tracked.txt": f"edit {i}\n".encode()})
        before = self.snapshot_source()
        root = self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "conflicted")
        steps = self.db.connection.execute(
            "SELECT * FROM integration_steps ORDER BY position"
        ).fetchall()
        self.assertEqual([r["state"] for r in steps], ["applied", "conflicted"])
        self.assertEqual(self.record()["checkpoint"], steps[0]["resulting_commit"])
        self.assertIsNone(steps[1]["resulting_commit"])
        self.assertIn(b"tracked.txt", git(root, "ls-files", "--unmerged"))
        evidence = json.loads(self.db.paths.resolve(steps[1]["evidence_path"]).read_text())
        self.assertIn("tracked.txt", evidence["conflicting_paths"])
        self.assertTrue(all(t.accepted for t in coordinator._tasks()))
        self.assertEqual(coordinator.inspect()[1].state.value, "failed")
        self.assertEqual(self.snapshot_source(), before)
        self.assertEqual(
            self.db.connection.execute(
                "SELECT count(*) FROM change_bundles b WHERE NOT EXISTS "
                "(SELECT 1 FROM integration_steps s WHERE s.attempt_id=b.attempt_id "
                "AND s.state='applied')"
            ).fetchone()[0],
            2,
        )

    def test_duplicate_added_path_conflicts(self) -> None:
        coordinator, dispatches = self.graph()
        for i, dispatch in enumerate(dispatches):
            self.accept(coordinator, dispatch, {"new.txt": f"{i}\n".encode()})
        self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "conflicted")

    def test_missing_or_modified_bundle_cannot_integrate(self) -> None:
        coordinator, dispatches = self.graph(1)
        self.accept(coordinator, dispatches[0], {"new.txt": b"data"})
        row = self.db.connection.execute("SELECT manifest_path FROM change_bundles").fetchone()
        patch_path = self.db.paths.resolve(row[0]).with_name("bundle.patch")
        patch_path.chmod(0o600)
        patch_path.write_text("tamper")
        self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "failed")
        self.assertEqual(self.record()["checkpoint"], self.commit)
        self.assertTrue(coordinator._tasks()[0].accepted)

    def test_interruption_after_git_write_never_advances_verified_checkpoint(self) -> None:
        coordinator, dispatches = self.graph(1)
        self.accept(coordinator, dispatches[0], {"new.txt": b"data"})
        original = Integration._git

        def interrupted(owner: Integration, root: Path, *args: str, limit: int = 1048576) -> bytes:
            data = original(owner, root, *args, limit=limit)
            if args[0] == "update-ref":
                raise WorkspaceError("simulated interruption")
            return data

        before = self.snapshot_source()
        with patch.object(Integration, "_git", interrupted):
            root = self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "interrupted")
        self.assertEqual(self.record()["checkpoint"], self.commit)
        self.assertNotEqual(git(root, "rev-parse", "HEAD").decode().strip(), self.commit)
        step = self.db.connection.execute("SELECT * FROM integration_steps").fetchone()
        self.assertIsNone(step["resulting_commit"])
        self.assertEqual(self.snapshot_source(), before)
        self.assertTrue(coordinator.inspect()[2].cleanup_hold)
        from ai_orchestrator.orchestration.supervisor import Supervisor

        self.assertTrue(Supervisor(self.config, self.store).reconciliation_required)
        with self.assertRaises(OwnershipError):
            self.integrate(coordinator)

    def test_cancel_after_apply_retains_evidence_and_stops_commit(self) -> None:
        coordinator, dispatches = self.graph(1)
        self.accept(coordinator, dispatches[0], {"new.txt": b"data"})
        original = Integration._git
        cancel = threading.Event()

        def interrupted(owner: Integration, root: Path, *args: str, limit: int = 1048576) -> bytes:
            data = original(owner, root, *args, limit=limit)
            if args[0] == "apply":
                cancel.set()
            return data

        with patch.object(Integration, "_git", interrupted):
            Integration(coordinator, cancel).run()
        self.assertEqual(self.record()["state"], "cancelled")
        self.assertEqual(self.record()["checkpoint"], self.commit)
        step = self.db.connection.execute("SELECT * FROM integration_steps").fetchone()
        self.assertIsNotNone(step["evidence_path"])

    def test_bundle_rejects_unsafe_types_limits_and_captures_runtime_exclusions(self) -> None:
        coordinator, dispatches = self.graph(1)
        root = self.accept(coordinator, dispatches[0], {})
        workspace = self.store.workspaces.get(dispatches[0].workspace_id)

        def capture(**limits: int) -> dict[str, object]:
            directory = self.db.paths.directory(f"capture/{uuid4()}")
            review = capture_changes(
                workspace,
                self.repo,
                directory,
                threading.Event(),
                time.monotonic() + 30,
                complete_bundle=True,
                patch_limit=limits.get("patch", 1048576),
                file_limit=limits.get("file", 1048576),
                count_limit=limits.get("count", 4096),
            )
            if review["complete"]:
                manifest = json.loads((directory / "bundle.json").read_text())
                self.assertFalse(
                    any(
                        item["path"].startswith(".ai-orchestrator-inputs/")
                        or item["path"] == FINAL_MESSAGE
                        for item in manifest["files"]
                    )
                )
            return review

        (root / "link").symlink_to("/etc/passwd")
        self.assertFalse(capture()["complete"])
        (root / "link").unlink()
        os.mkfifo(root / "fifo")
        self.assertFalse(capture()["complete"])
        (root / "fifo").unlink()
        (root / "huge").write_bytes(b"a" * 100)
        self.assertFalse(capture(file=10)["complete"])
        self.assertFalse(capture(patch=10)["complete"])
        self.assertFalse(capture(count=1)["complete"])
        (root / "huge").unlink()
        (root / ".ai-orchestrator-inputs").mkdir()
        (root / ".ai-orchestrator-inputs" / "input").write_text("not exported")
        (root / FINAL_MESSAGE).write_text("not exported")
        self.assertTrue(capture()["complete"])

    def test_partial_preview_keeps_failed_task_outcome(self) -> None:
        coordinator, dispatches = self.graph()
        self.accept(coordinator, dispatches[0], {"new.txt": b"accepted work"})
        coordinator.finish(
            dispatches[1].id, cleanup_confirmed=True, failure="failed", at=datetime.now(UTC)
        )
        root = self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "partial")
        self.assertTrue(self.record()["partial"])
        self.assertEqual((root / "new.txt").read_bytes(), b"accepted work")
        self.assertEqual(coordinator.inspect()[1].state.value, "failed")
        self.assertTrue(coordinator._tasks()[0].accepted)
        self.assertEqual(coordinator._tasks()[1].task.state.value, "failed")

    def test_missing_bundle_is_explicit_failure(self) -> None:
        coordinator, dispatches = self.graph(1)
        self.accept(coordinator, dispatches[0], {})
        self.db.connection.execute("DELETE FROM change_bundles")
        self.integrate(coordinator)
        self.assertEqual(self.record()["state"], "failed")
        self.assertEqual(self.record()["checkpoint"], self.commit)

    def test_staged_submodule_cannot_disappear_from_bundle(self) -> None:
        coordinator, dispatches = self.graph(1)
        root = self.accept(coordinator, dispatches[0], {})
        git(root, "update-index", "--add", "--cacheinfo", f"160000,{self.commit},module")
        (root / "module").mkdir()
        workspace = self.store.workspaces.get(dispatches[0].workspace_id)
        directory = self.db.paths.directory("submodule-review")
        review = capture_changes(
            workspace,
            self.repo,
            directory,
            threading.Event(),
            time.monotonic() + 30,
            patch_limit=1048576,
            file_limit=1048576,
            count_limit=4096,
            complete_bundle=True,
        )
        self.assertFalse(review["complete"])

    def test_integration_migration_rolls_back_and_preserves_v5_history(self) -> None:
        import sqlite3
        from importlib.resources import files

        coordinator, dispatches = self.graph(1)
        self.accept(coordinator, dispatches[0], {})
        attempt = self.store.attempts.get(dispatches[0].attempt_id)
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE run_reports; DROP TABLE combined_check_results; "
            "DROP TABLE run_validations; "
            "DROP TABLE integration_steps; DROP TABLE integrations; DROP TABLE change_bundles; "
            "DROP TABLE inspection_requests; DROP TABLE input_deliveries; "
            "DROP TABLE client_selections; "
            "DELETE FROM schema_migrations WHERE version>=6; PRAGMA user_version=5;"
            "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; "
            "DROP TABLE data_cleanup; "
        )
        with Database(self.config.state_dir, read_only=True) as database:
            self.assertEqual(Store(database).attempts.get(dispatches[0].attempt_id), attempt)
        resource = files("ai_orchestrator.storage").joinpath("migrations/006_integration.sql")
        with patch("ai_orchestrator.storage.database.files") as mocked:
            mocked.return_value.joinpath.return_value.read_text.return_value = (
                resource.read_text() + "\nINVALID SQL;\n"
            )
            with self.assertRaises(sqlite3.OperationalError):
                Database(self.config.state_dir)
        self.assertEqual(self.db.connection.execute("PRAGMA user_version").fetchone()[0], 5)
        self.assertIsNone(
            self.db.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='change_bundles'"
            ).fetchone()
        )
        with Database(self.config.state_dir) as database:
            self.assertEqual(Store(database).attempts.get(dispatches[0].attempt_id), attempt)
            self.assertEqual(database.connection.execute("PRAGMA foreign_key_check").fetchall(), [])
