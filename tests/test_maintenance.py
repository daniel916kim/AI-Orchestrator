"""Portable evidence, exact deletion, interruption and foreign-path regressions."""

import io
import json
import threading
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import test_integration

from ai_orchestrator.cli import main
from ai_orchestrator.orchestration.ipc import Ownership
from ai_orchestrator.orchestration.maintenance import (
    MaintenanceError,
    cleanup_execute,
    cleanup_preview,
    export_run,
    inspect_export,
    maintenance_lock,
    require_no_pending_cleanup,
)
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.repositories import Store


class MaintenanceTests(test_integration.IntegrationFixture):
    def completed(self) -> tuple[UUID, Path]:
        coordinator, dispatches = self.graph(count=1)
        workspace = self.accept(coordinator, dispatches[0], {"changed.txt": b"changed\n"})
        self.integrate(coordinator)
        validator = RunValidator(coordinator, threading.Event())
        validator.validate()
        validator.publish()
        self.assertEqual(str(self.store.runs.get(coordinator.run_id).state), "succeeded")
        return coordinator.run_id, workspace

    def test_active_export_is_partial_at_consistent_cursor_without_discovery(self) -> None:
        coordinator, _ = self.graph(count=1)
        destination = self.root / "export"
        with patch("shutil.which", side_effect=AssertionError("no discovery")):
            manifest = export_run(self.db.paths.root, coordinator.run_id, destination)
            exported = inspect_export(destination)
        self.assertTrue(manifest["partial"])
        self.assertEqual(manifest["last_event_id"], exported["history"]["last_event_id"])
        self.assertFalse((destination / "state.sqlite3").exists())
        self.assertEqual(destination.stat().st_mode & 0o777, 0o700)
        self.assertTrue(all(p.stat().st_mode & 0o077 == 0 for p in destination.iterdir()))
        self.assertTrue(any(p.name.startswith("submitted_tasks-") for p in destination.iterdir()))
        with self.assertRaises(ValueError):
            export_run(self.db.paths.root, coordinator.run_id, destination)

    def test_export_survives_workspace_loss_and_detects_digest_tampering(self) -> None:
        run_id, workspace = self.completed()
        destination = self.root / "export"
        manifest = export_run(self.db.paths.root, run_id, destination)
        exported_artifacts = [
            f
            for f in manifest["files"]
            if str(f["source_reference"]).endswith("/workspace/result.txt")
        ]
        self.assertEqual(len(exported_artifacts), 1)
        self.assertEqual((destination / exported_artifacts[0]["path"]).read_bytes(), b"accepted\n")
        workspace.rename(workspace.with_name("unavailable"))
        self.assertEqual(inspect_export(destination)["manifest"]["run_id"], str(run_id))
        (destination / "history.json").write_bytes(b"{}")
        with self.assertRaises(ValueError):
            inspect_export(destination)

    def test_export_transcripts_are_deliberate_and_symlinks_never_dereferenced(self) -> None:
        run_id, workspace = self.completed()
        session = self.db.connection.execute(
            "SELECT id FROM sessions WHERE run_id=?", (str(run_id),)
        ).fetchone()[0]
        directory = self.db.paths.directory(f"transcripts/{session}")
        (directory / "raw.bin").write_bytes(b"private output")
        (directory / "raw.bin").chmod(0o600)
        secret = self.root / "login-secret"
        secret.write_bytes(b"NEVER EXPORT")
        (workspace / "result.txt").unlink()
        (workspace / "result.txt").symlink_to(secret)
        no_output = export_run(self.db.paths.root, run_id, self.root / "no-output")
        self.assertFalse(
            any(str(f["source_reference"]).startswith("transcripts/") for f in no_output["files"])
        )
        self.assertTrue(any("result.txt" in m["reference"] for m in no_output["missing_content"]))
        output = export_run(self.db.paths.root, run_id, self.root / "output", transcripts=True)
        self.assertTrue(
            any(str(f["source_reference"]).endswith("raw.bin") for f in output["files"])
        )
        self.assertFalse(
            any(b"NEVER EXPORT" in p.read_bytes() for p in (self.root / "output").iterdir())
        )

    def test_preview_is_read_only_and_active_cleanup_is_refused(self) -> None:
        coordinator, _ = self.graph(count=1)
        before = self.db.path.read_bytes()
        paths = set(self.db.paths.root.rglob("*"))
        preview = cleanup_preview(self.db.paths.root, coordinator.run_id)
        self.assertIsNotNone(preview["blocked"])
        self.assertEqual(before, self.db.path.read_bytes())
        self.assertEqual(paths, set(self.db.paths.root.rglob("*")))
        with self.assertRaises(ValueError):
            cleanup_execute(self.db.paths.root, coordinator.run_id, ["workspace:" + str(uuid4())])

    def test_workspace_requires_artifact_selection_and_preserves_source(self) -> None:
        run_id, workspace = self.completed()
        source = self.snapshot_source()
        preview = cleanup_preview(self.db.paths.root, run_id)
        workspace_id = next(
            r["id"] for r in preview["resources"] if r["id"].startswith("workspace:")
        )
        artifacts = [r["id"] for r in preview["resources"] if r["id"].startswith("artifact:")]
        with self.assertRaises(ValueError):
            cleanup_execute(self.db.paths.root, run_id, [workspace_id])
        self.assertTrue(workspace.exists())
        cleanup_execute(self.db.paths.root, run_id, [workspace_id, *artifacts])
        self.assertFalse(workspace.exists())
        self.assertEqual(self.snapshot_source(), source)
        result = cleanup_execute(self.db.paths.root, run_id, [workspace_id, *artifacts])
        self.assertTrue(all(r["state"] == "deleted" for r in result["deletions"]))
        history = inspect_run(self.store, run_id)
        artifacts_history = history["artifacts"]
        assert isinstance(artifacts_history, list)
        self.assertFalse(artifacts_history[0]["content_available"])
        self.assertTrue(history["content_deletions"])
        manifest = export_run(self.db.paths.root, run_id, self.root / "after-cleanup")
        self.assertTrue(any("result.txt" in m["reference"] for m in manifest["missing_content"]))

    def test_cleanup_excludes_supervisor_and_exports(self) -> None:
        run_id, _ = self.completed()
        resource = next(
            r["id"]
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["id"].startswith("artifact:")
        )
        with Ownership(self.db.paths.root), self.assertRaises(MaintenanceError):
            cleanup_execute(self.db.paths.root, run_id, [resource])
        with (
            maintenance_lock(self.db.paths.root, exclusive=True),
            self.assertRaises(MaintenanceError),
        ):
            export_run(self.db.paths.root, run_id, self.root / "export")
        with (
            maintenance_lock(self.db.paths.root, exclusive=True),
            self.assertRaises(MaintenanceError),
        ):
            cleanup_execute(self.db.paths.root, run_id, [resource])

    def test_deletion_before_commit_resumes_and_fences_startup(self) -> None:
        run_id, _ = self.completed()
        row = next(
            r
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["id"].startswith("artifact:")
        )
        from ai_orchestrator.orchestration import maintenance

        original = maintenance._delete

        def crash(store: Store, plan: dict[str, Any]) -> None:
            original(store, plan)
            raise RuntimeError("crash after unlink")

        with (
            patch.object(maintenance, "_delete", side_effect=crash),
            self.assertRaises(RuntimeError),
        ):
            cleanup_execute(self.db.paths.root, run_id, [row["id"]])
        self.assertFalse((self.db.paths.root / row["path"]).exists())
        with self.assertRaises(ValueError):
            require_no_pending_cleanup(self.store)
        cleanup_execute(self.db.paths.root, run_id, [row["id"]])
        require_no_pending_cleanup(self.store)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM data_cleanup").fetchone()[0], 1
        )

    def test_parent_substitution_refuses_cleanup_and_preserves_foreign_file(self) -> None:
        run_id, workspace = self.completed()
        row = next(
            r
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["id"].startswith("artifact:")
        )
        foreign = self.root / "foreign"
        foreign.mkdir()
        (foreign / "result.txt").write_text("foreign")
        from ai_orchestrator.orchestration import maintenance

        original = maintenance._delete

        def substitute(store: Store, plan: dict[str, Any]) -> None:
            workspace.rename(workspace.with_name("preserved"))
            workspace.symlink_to(foreign, target_is_directory=True)
            original(store, plan)

        with (
            patch.object(maintenance, "_delete", side_effect=substitute),
            self.assertRaises(OSError),
        ):
            cleanup_execute(self.db.paths.root, run_id, [row["id"]])
        self.assertEqual((foreign / "result.txt").read_text(), "foreign")

    def test_unconfirmed_cleanup_and_foreign_resource_are_refused(self) -> None:
        run_id, _ = self.completed()
        with self.assertRaises(ValueError):
            cleanup_execute(self.db.paths.root, run_id, ["artifact:" + str(uuid4())])
        self.db.connection.execute("DELETE FROM events WHERE kind='cleanup_observed'")
        self.assertIsNotNone(cleanup_preview(self.db.paths.root, run_id)["blocked"])

    def test_transcript_deletion_is_explicit_and_leaves_artifacts(self) -> None:
        run_id, workspace = self.completed()
        resource = next(
            r
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["id"].startswith("transcript:")
        )
        directory = self.db.paths.directory(resource["path"])
        (directory / "raw.bin").write_bytes(b"output")
        cleanup_execute(self.db.paths.root, run_id, [resource["id"]])
        self.assertFalse(directory.exists())
        self.assertTrue((workspace / "result.txt").exists())
        self.assertTrue(json.dumps(inspect_run(self.store, run_id)))

    def test_export_includes_task_scoped_records_and_retention_ranges(self) -> None:
        run_id, _ = self.completed()
        task = self.db.connection.execute(
            "SELECT id FROM tasks WHERE run_id=?", (str(run_id),)
        ).fetchone()[0]
        self.db.connection.execute(
            "INSERT INTO handoff_failures VALUES (?,?)", (task, "recorded failure")
        )
        destination = self.root / "export"
        manifest = export_run(self.db.paths.root, run_id, destination)
        self.assertTrue((destination / "handoff_failures-0.json").exists())
        self.assertTrue(manifest["transcript_retention"])

    def test_cleaned_run_leaves_no_recovery_hold_and_labels_missing_content(self) -> None:
        run_id, _ = self.completed()
        source = self.snapshot_source()
        selected = [
            r["id"]
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["present"] and not r.get("referenced")
        ]
        self.assertTrue(any(r.startswith("integration:") for r in selected))
        cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertEqual(self.snapshot_source(), source)
        self.assertFalse(Reconciliation(self.store, str(uuid4())).startup())
        manifest = export_run(self.db.paths.root, run_id, self.root / "export")
        self.assertIn("explicit_cleanup", {m["reason"] for m in manifest["missing_content"]})

    def test_interrupted_worktree_removal_resumes_and_removes_run_ref(self) -> None:
        run_id, workspace = self.completed()
        resources = cleanup_preview(self.db.paths.root, run_id)["resources"]
        selected = [r["id"] for r in resources if r["id"].startswith(("workspace:", "artifact:"))]
        ref = next(r["run_owned_ref"] for r in resources if r["id"].startswith("workspace:"))
        self.assertTrue((workspace / ".git").is_file())  # Linked worktree of the source.
        from ai_orchestrator.orchestration import maintenance

        original = git

        def crash(repository: Path, *arguments: str) -> bytes:
            if arguments[0] == "update-ref":
                raise RuntimeError("crash after worktree removal")
            return original(repository, *arguments)

        with patch.object(maintenance, "git", side_effect=crash), self.assertRaises(RuntimeError):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertFalse(workspace.exists())
        result = cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(all(r["state"] == "deleted" for r in result["deletions"]))
        self.assertFalse(git(self.repo, "for-each-ref", ref))

    def test_cli_reports_refusal_reason(self) -> None:
        run_id, _ = self.completed()
        arguments = ["cleanup", "execute", str(run_id), "--resource", "artifact:" + str(uuid4())]
        with patch("sys.stderr", new_callable=io.StringIO) as stderr:
            code = main([*arguments, "--state-dir", str(self.db.paths.root)])
        self.assertEqual(code, 4)
        self.assertIn("unknown or foreign resource ID", stderr.getvalue())

    def test_cli_exports_and_inspects_offline(self) -> None:
        run_id, _ = self.completed()
        destination = str(self.root / "export")
        state = ["--state-dir", str(self.db.paths.root)]
        with patch("sys.stdout", new_callable=io.StringIO):
            self.assertEqual(main(["run", "export", str(run_id), destination, *state]), 0)
        with patch("sys.stdout", new_callable=io.StringIO) as stdout:
            self.assertEqual(main(["run", "inspect-export", destination, *state]), 0)
        self.assertEqual(json.loads(stdout.getvalue())["manifest"]["run_id"], str(run_id))
