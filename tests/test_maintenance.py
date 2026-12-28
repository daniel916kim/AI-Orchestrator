"""Portable evidence, exact deletion, interruption and foreign-path regressions."""

import asyncio
import errno
import io
import json
import os
import shutil
import threading
from dataclasses import replace
from pathlib import Path
from typing import Any, cast
from unittest.mock import patch
from uuid import UUID, uuid4

import test_integration
import test_supervisor

from ai_orchestrator.cli import main
from ai_orchestrator.domain.models import ContainerSettings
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
from ai_orchestrator.orchestration.review import capture_changes
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import Database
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

    def test_export_rejects_report_content_that_differs_from_durable_digest(self) -> None:
        run_id, _ = self.completed()
        reference = self.db.connection.execute(
            "SELECT path FROM run_reports WHERE run_id=?", (str(run_id),)
        ).fetchone()[0]
        (self.db.paths.root / reference).write_bytes(b"replaced report\n")
        destination = self.root / "changed-report"
        manifest = export_run(self.db.paths.root, run_id, destination)
        self.assertIn(
            {"reference": reference, "reason": "recorded_digest_mismatch"},
            manifest["missing_content"],
        )
        self.assertFalse(any(entry["source_reference"] == reference for entry in manifest["files"]))
        self.assertEqual(inspect_export(destination)["manifest"], manifest)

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

    def test_portable_workspace_partial_deletion_resumes_without_source_changes(self) -> None:
        self.config = replace(
            self.config,
            clients=(
                replace(
                    self.config.clients[0],
                    container=ContainerSettings(
                        "sha256:" + "a" * 64, Path("/engine.sock"), nested_sandbox=True
                    ),
                ),
            ),
        )
        image = self.config.clients[0].container
        assert image is not None

        def portable_capture(*args: Any, **kwargs: Any) -> dict[str, Any]:
            return capture_changes(*args, **kwargs, portable=True)

        with (
            patch.dict(
                "ai_orchestrator.adapters.codex_linux.VERIFIED_LINUX_IMAGES",
                {image.image: self.config.clients[0].tested_versions[0]},
            ),
            patch.object(test_integration, "capture_changes", side_effect=portable_capture),
        ):
            run_id, workspace = self.completed()
        self.assertTrue((workspace / ".git").is_dir())
        source = self.snapshot_source()
        selected = [
            r["id"]
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["id"].startswith(("workspace:", "artifact:"))
        ]
        from ai_orchestrator.orchestration import maintenance

        original = maintenance._remove_tree

        def interrupted(parent: int, name: str) -> None:
            if name == "workspace":
                shutil.rmtree(workspace / ".git")
                raise OSError(errno.EIO, "interrupted portable removal")
            original(parent, name)

        with (
            patch.object(maintenance, "_remove_tree", side_effect=interrupted),
            self.assertRaises(OSError),
        ):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(workspace.exists())
        self.assertFalse((workspace / ".git").exists())
        result = cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(all(r["state"] == "deleted" for r in result["deletions"]))
        self.assertFalse(workspace.exists())
        self.assertEqual(self.snapshot_source(), source)

    def test_interruption_inside_worktree_remove_resumes_exact_owned_removal(self) -> None:
        unrelated = self.root / "unrelated-worktree"
        git(self.repo, "worktree", "add", "-b", "unrelated", str(unrelated))
        registry_before = git(self.repo, "worktree", "list", "--porcelain", "-z")
        run_id, workspace = self.completed()
        source = self.snapshot_source()
        selected = [
            r["id"]
            for r in cleanup_preview(self.db.paths.root, run_id)["resources"]
            if r["id"].startswith(("workspace:", "artifact:"))
        ]
        from ai_orchestrator.orchestration import maintenance

        def interrupted(repository: Path, *arguments: str) -> bytes:
            if arguments[:2] == ("worktree", "remove"):
                (workspace / ".git").unlink()
                (workspace / "tracked.txt").unlink()
                raise OSError(errno.EIO, "interrupted worktree removal")
            return git(repository, *arguments)

        with patch.object(maintenance, "git", side_effect=interrupted), self.assertRaises(OSError):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(workspace.exists())
        resource = next(identity for identity in selected if identity.startswith("workspace:"))
        plan = json.loads(
            self.db.connection.execute(
                "SELECT plan FROM data_cleanup WHERE resource_id=?", (resource,)
            ).fetchone()[0]
        )
        changed = (
            git(
                self.repo,
                "commit-tree",
                self.commit + "^{tree}",
                "-p",
                self.commit,
                "-m",
                "Unrelated ref change",
            )
            .decode()
            .strip()
        )
        git(self.repo, "update-ref", plan["branch"], changed)
        with self.assertRaisesRegex(ValueError, "run ref changed"):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(workspace.exists())
        git(self.repo, "update-ref", plan["branch"], plan["head"])
        metadata = Path(plan["common"]) / plan["git_directory"]
        binding = (metadata / "gitdir").read_bytes()
        (metadata / "gitdir").write_bytes(str(unrelated / ".git").encode() + b"\n")
        with self.assertRaises(MaintenanceError):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(workspace.exists())
        (metadata / "gitdir").write_bytes(binding)
        saved_metadata = self.root / "saved-worktree-metadata"
        metadata.rename(saved_metadata)
        shutil.copytree(saved_metadata, metadata)
        with self.assertRaisesRegex(MaintenanceError, "metadata identity changed"):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(workspace.exists())
        shutil.rmtree(metadata)
        saved_metadata.rename(metadata)
        original_link = os.link

        def crash_after_link(*args: Any, **kwargs: Any) -> None:
            original_link(*args, **kwargs)
            raise RuntimeError("second crash after atomic Git link restoration")

        with (
            patch(
                "ai_orchestrator.orchestration.maintenance.os.link", side_effect=crash_after_link
            ),
            self.assertRaisesRegex(RuntimeError, "second crash"),
        ):
            cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertEqual(
            (workspace / ".git").read_bytes(), b"gitdir: " + os.fsencode(metadata) + b"\n"
        )
        result = cleanup_execute(self.db.paths.root, run_id, selected)
        self.assertTrue(all(r["state"] == "deleted" for r in result["deletions"]))
        self.assertFalse(workspace.exists())
        self.assertNotIn(str(workspace).encode(), git(self.repo, "worktree", "list", "--porcelain"))
        self.assertEqual(git(self.repo, "worktree", "list", "--porcelain", "-z"), registry_before)
        self.assertEqual((unrelated / "tracked.txt").read_text(), "committed\n")
        self.assertEqual(self.snapshot_source(), source)

    def test_export_publication_faults_preserve_source_and_refuse_incomplete_output(self) -> None:
        run_id, _ = self.completed()
        source = self.snapshot_source()
        original = os.rename
        for failure in (errno.ENOSPC, errno.EACCES):
            with self.subTest(errno=failure):
                destination = self.root / f"export-{failure}"
                moved: list[str] = []

                def interrupted(
                    source: str,
                    target: str,
                    *,
                    src_dir_fd: int,
                    dst_dir_fd: int,
                    moved: list[str] = moved,
                    failure: int = failure,
                ) -> None:
                    if moved:
                        raise OSError(failure, "publication fault")
                    moved.append(source)
                    original(source, target, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

                with (
                    patch("ai_orchestrator.orchestration.maintenance.os.rename", new=interrupted),
                    self.assertRaises(OSError),
                ):
                    export_run(self.db.paths.root, run_id, destination)
                self.assertTrue(destination.is_dir())
                self.assertFalse((destination / "COMPLETE").exists())
                with self.assertRaises((OSError, ValueError)):
                    inspect_export(destination)
                self.assertEqual(self.snapshot_source(), source)
                retry = self.root / f"retry-{failure}"
                export_run(self.db.paths.root, run_id, retry)
                self.assertEqual(inspect_export(retry)["manifest"]["run_id"], str(run_id))

    def test_export_destination_substitution_cannot_redirect_publication(self) -> None:
        run_id, _ = self.completed()
        destination, retained, foreign = (
            self.root / name for name in ("export", "retained", "foreign")
        )
        foreign.mkdir(mode=0o700)
        sentinel = foreign / "sentinel"
        sentinel.write_text("unrelated")
        original = os.rename

        def substitute(source: str, target: str, *, src_dir_fd: int, dst_dir_fd: int) -> None:
            if not retained.exists():
                original(destination, retained)
                destination.symlink_to(foreign, target_is_directory=True)
            original(source, target, src_dir_fd=src_dir_fd, dst_dir_fd=dst_dir_fd)

        with (
            patch("ai_orchestrator.orchestration.maintenance.os.rename", new=substitute),
            self.assertRaisesRegex(MaintenanceError, "destination changed"),
        ):
            export_run(self.db.paths.root, run_id, destination)
        self.assertEqual(list(foreign.iterdir()), [sentinel])
        self.assertEqual(sentinel.read_text(), "unrelated")
        self.assertFalse((retained / "COMPLETE").exists())
        with self.assertRaises((OSError, ValueError)):
            inspect_export(retained)

    def test_export_completion_write_fault_never_marks_content_complete(self) -> None:
        run_id, _ = self.completed()
        destination = self.root / "incomplete"
        from ai_orchestrator.orchestration import maintenance

        original = maintenance._write

        def fault(path: Path, data: bytes, *, dir_fd: int | None = None) -> None:
            if path.name == "COMPLETE":
                raise OSError(errno.ENOSPC, "completion marker disk full")
            original(path, data, dir_fd=dir_fd)

        with patch.object(maintenance, "_write", side_effect=fault), self.assertRaises(OSError):
            export_run(self.db.paths.root, run_id, destination)
        self.assertTrue((destination / "manifest.json").is_file())
        self.assertFalse((destination / "COMPLETE").exists())
        with self.assertRaises((OSError, ValueError)):
            inspect_export(destination)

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


class LiveMaintenanceTests(test_supervisor.SupervisorFixture):
    async def test_export_snapshot_survives_concurrent_supervisor_cancellation(self) -> None:
        client = await self.launch()
        run = await self.start(client)
        await self.pending(client, run)
        snapshot_ready, release = threading.Event(), threading.Event()
        destination = self.root / "export"

        def hold_snapshot(store: Store, run_id: UUID) -> dict[str, Any]:
            history = inspect_run(store, run_id)
            snapshot_ready.set()
            if not release.wait(15):
                raise TimeoutError("export snapshot handshake expired")
            return history

        with patch(
            "ai_orchestrator.orchestration.maintenance.inspect_run", side_effect=hold_snapshot
        ):
            exporting = asyncio.create_task(
                asyncio.to_thread(export_run, self.state, UUID(str(run["run_id"])), destination)
            )
            try:
                self.assertTrue(await asyncio.to_thread(snapshot_ready.wait, 10))
                self.assertNotIn("error", await client.request("cancel", {"run_id": run["run_id"]}))
                async with asyncio.timeout(10):
                    while (
                        cast(dict[str, Any], (await self.inspect(client, run))["run"])["record"][
                            "state"
                        ]
                        != "cancelled"
                    ):
                        await asyncio.sleep(0.02)
                with Database(self.state, read_only=True) as database:
                    live_cursor = database.connection.execute(
                        "SELECT max(id) FROM events"
                    ).fetchone()[0]
            finally:
                release.set()
                manifest = await asyncio.wait_for(exporting, 15)
        exported = inspect_export(destination)
        self.assertTrue(manifest["partial"])
        self.assertLess(manifest["last_event_id"], live_cursor)
        self.assertEqual(manifest["last_event_id"], exported["history"]["last_event_id"])
        for page in destination.glob("events-*.json"):
            self.assertTrue(
                all(
                    event["id"] <= manifest["last_event_id"]
                    for event in json.loads(page.read_text())
                )
            )
