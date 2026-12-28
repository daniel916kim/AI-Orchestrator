"""Serial integration in a private repository. Durable intents are never replayed."""

import json
import os
import threading
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.domain.planning import RunPhase
from ai_orchestrator.storage.planning import PlanningRepository

from .bundles import safe_path
from .coordinator import Coordinator, OwnershipError
from .handoffs import verified_bytes
from .scheduler import TERMINAL_TASKS
from .workspaces import WorkspaceError, bounded_git, write_private_json


class IntegrationCancelled(ValueError):
    pass


class Integration:
    def __init__(self, coordinator: Coordinator, cancel: threading.Event) -> None:
        self.coordinator = coordinator
        self.store = coordinator.store
        self.db = self.store.db
        self.cancel = cancel
        self.deadline = time.monotonic() + min(
            300, self.store.runs.get(coordinator.run_id).limits.active_seconds_per_task
        )
        self.clean = True

    def _active(self) -> None:
        self.coordinator._active()
        if self.cancel.is_set():
            raise IntegrationCancelled("integration cancelled")
        if time.monotonic() >= self.deadline:
            raise WorkspaceError("integration deadline exceeded")

    def _git(self, root: Path, *args: str, limit: int = 1048576) -> bytes:
        self._active()
        try:
            return bounded_git(
                root,
                args,
                limit=limit,
                timeout=min(30, self.deadline - time.monotonic()),
                isolated_config=True,
                cancel=self.cancel,
                config=(
                    "-c",
                    "user.name=AI Orchestrator",
                    "-c",
                    "user.email=orchestrator@localhost",
                    "-c",
                    "commit.gpgsign=false",
                    "-c",
                    "core.attributesFile=/dev/null",
                    "-c",
                    "core.autocrlf=false",
                ),
            )
        except WorkspaceError as error:
            self.clean &= not error.cleanup_uncertain
            raise

    def _evidence(self, root: Path, directory: Path, step: str, reason: str) -> str:
        # Read evidence even after cancellation; each operation still has a bounded deadline.
        def read(*args: str) -> str:
            try:
                return os.fsdecode(
                    bounded_git(root, args, limit=262144, timeout=5, isolated_config=True)
                )
            except WorkspaceError as error:
                self.clean &= not error.cleanup_uncertain
                return "evidence_unavailable"

        path = directory / f"{step}.json"
        write_private_json(
            path,
            {
                "schema_version": 1,
                "reason": reason,
                "unmerged_index": read("ls-files", "--unmerged", "-z"),
                "conflicting_paths": read("diff", "--name-only", "--diff-filter=U", "-z"),
                "status": read("status", "--porcelain=v1", "-z", "--untracked-files=all"),
            },
        )
        return path.relative_to(self.db.paths.root).as_posix()

    def _bundle(self, attempt: str, base: str) -> Path:
        row = self.db.connection.execute(
            "SELECT * FROM change_bundles WHERE attempt_id=? AND run_id=?",
            (attempt, str(self.coordinator.run_id)),
        ).fetchone()
        if row is None or row["base_commit"] != base:
            raise ValueError("complete bundle missing or base mismatch")
        path = self.db.paths.resolve(row["manifest_path"])
        data = verified_bytes(
            self.db.paths.root, row["manifest_path"], path.lstat().st_size, row["manifest_sha256"]
        )
        if len(data) > 4 * 1024 * 1024:
            raise ValueError("manifest exceeds limit")
        manifest = json.loads(data)
        if (
            manifest.get("schema_version") != 1
            or manifest.get("complete") is not True
            or manifest.get("base_commit") != base
            or manifest.get("patch") != "bundle.patch"
            or len(manifest["files"]) > 4096
        ):
            raise ValueError("incomplete or unsupported bundle")
        for item in manifest["files"]:
            safe_path(item["path"])
            if any(
                item[field] not in ("000000", "100644", "100755")
                for field in ("old_mode", "new_mode")
            ):
                raise ValueError("unsupported bundle type")
        patch = path.parent / "bundle.patch"
        verified_bytes(
            self.db.paths.root,
            patch.relative_to(self.db.paths.root).as_posix(),
            manifest["patch_size"],
            manifest["patch_sha256"],
        )
        return patch

    def run(self) -> None:
        coordinator = self.coordinator
        run_id = str(coordinator.run_id)
        tasks = coordinator._tasks()
        if not all(t.task.state in TERMINAL_TASKS for t in tasks):
            raise ValueError("integration requires settled task outcomes")
        capacity = coordinator._capacity()
        if (
            capacity.cleanup_hold
            or capacity.occupied_sessions
            or capacity.occupied_validations
            or capacity.occupied_preparations
        ):
            raise OwnershipError("integration blocked by cleanup hold")
        if self.db.connection.execute(
            "SELECT 1 FROM integrations WHERE run_id=?", (run_id,)
        ).fetchone():
            raise OwnershipError("existing integration requires inspection; replay forbidden")
        submission = self.db.connection.execute(
            "SELECT repository,base_commit FROM run_submissions WHERE run_id=?", (run_id,)
        ).fetchone()
        base = submission["base_commit"]
        partial = not all(t.accepted for t in tasks)
        accepted = [t for t in tasks if t.accepted]
        directory = self.db.paths.directory(f"runs/{run_id}/integration")
        root = directory / "workspace"
        branch = f"ai-orchestrator/integration/{run_id}/{uuid4()}"
        # Even setup is journalled before creating a Git repository or branch.
        with coordinator._transaction():
            self._active()
            planning = self.db.connection.execute(
                "SELECT phase,revision FROM planning_runs WHERE run_id=?", (run_id,)
            ).fetchone()
            if planning:
                PlanningRepository(self.db).transition(
                    coordinator.run_id,
                    RunPhase.WORKER_EXECUTION,
                    planning["revision"],
                    RunPhase.INTEGRATION_VALIDATION,
                )
            self.db.connection.execute(
                "INSERT INTO integrations VALUES (?,1,?,?,?,?,'preparing',?,NULL)",
                (run_id, str(root), branch, base, base, int(partial)),
            )
            coordinator._event(
                "integration_intent", "Private integration setup reserved", datetime.now(UTC)
            )
        step: str | None = None
        state = "failed"
        checkpoint_write = False
        try:
            root.mkdir(mode=0o700)
            self._git(root, "init", "--quiet", "--template=")
            self._git(
                root,
                "-c",
                "protocol.file.allow=always",
                "fetch",
                "--quiet",
                "--depth=1",
                "--no-tags",
                "--no-recurse-submodules",
                "--no-write-fetch-head",
                "--",
                submission["repository"],
                base,
            )
            self._git(root, "checkout", "--quiet", "-b", branch, base)
            checkpoint = self._git(root, "rev-parse", "HEAD").decode().strip()
            if checkpoint != base:
                raise ValueError("integration base disagrees with recorded commit")
            with coordinator._transaction():
                self._active()
                self.db.connection.execute(
                    "UPDATE integrations SET state='running' WHERE run_id=?", (run_id,)
                )
            for position, task in enumerate(accepted):
                assert task.accepted_attempt is not None
                attempt = str(task.accepted_attempt.owner.attempt_id)
                patch = self._bundle(attempt, base)
                bundle = self.db.connection.execute(
                    "SELECT manifest_sha256 FROM change_bundles WHERE attempt_id=?", (attempt,)
                ).fetchone()[0]
                if (
                    self._git(root, "rev-parse", "HEAD").decode().strip() != checkpoint
                    or self._git(root, "symbolic-ref", "HEAD").decode().strip()
                    != f"refs/heads/{branch}"
                    or self._git(root, "status", "--porcelain=v1", "-z")
                ):
                    raise ValueError("integration checkpoint or ownership changed")
                step = str(uuid4())
                with coordinator._transaction():
                    self._active()
                    self.db.connection.execute(
                        "INSERT INTO integration_steps VALUES (?,?,?,?,?,?,NULL,'intent',NULL)",
                        (step, run_id, position, attempt, bundle, checkpoint),
                    )
                    coordinator._event(
                        "integration_step_intent", step, datetime.now(UTC), task.task.id
                    )
                state = "interrupted"
                # Three-way application uses original base blobs. Never choose a side.
                if patch.stat().st_size:
                    try:
                        self._git(
                            root,
                            "apply",
                            "--3way",
                            "--index",
                            "--whitespace=nowarn",
                            "--",
                            str(patch),
                        )
                    except WorkspaceError:
                        unmerged = self._git(root, "ls-files", "--unmerged", "-z")
                        state = "conflicted" if unmerged else "failed"
                        raise
                tree = self._git(root, "write-tree").decode().strip()
                commit = (
                    self._git(
                        root,
                        "commit-tree",
                        tree,
                        "-p",
                        checkpoint,
                        "-m",
                        f"Integrate accepted attempt {attempt}",
                    )
                    .decode()
                    .strip()
                )
                checkpoint_write = True
                self._git(root, "update-ref", f"refs/heads/{branch}", commit, checkpoint)
                if (
                    self._git(root, "rev-parse", "HEAD").decode().strip() != commit
                    or self._git(root, "rev-parse", "HEAD^{tree}").decode().strip() != tree
                    or self._git(root, "status", "--porcelain=v1", "-z")
                ):
                    raise ValueError("checkpoint verification failed")
                with coordinator._transaction():
                    self._active()
                    self.db.connection.execute(
                        "UPDATE integration_steps SET state='applied',resulting_commit=? "
                        "WHERE id=?",
                        (commit, step),
                    )
                    self.db.connection.execute(
                        "UPDATE integrations SET checkpoint=? WHERE run_id=?", (commit, run_id)
                    )
                    coordinator._event(
                        "integration_step_applied", step, datetime.now(UTC), task.task.id
                    )
                checkpoint = commit
                checkpoint_write = False
                step = None
                state = "failed"
            with coordinator._transaction():
                self._active()
                self.db.connection.execute(
                    "UPDATE integrations SET state=? WHERE run_id=?",
                    ("partial" if partial else "succeeded", run_id),
                )
                coordinator._event(
                    "integration_finished", "partial" if partial else "succeeded", datetime.now(UTC)
                )
        except (OSError, ValueError, RuntimeError) as error:
            self.clean &= not isinstance(error, WorkspaceError) or not error.cleanup_uncertain
            if checkpoint_write:
                state = "interrupted"
            elif self.cancel.is_set():
                state = "cancelled"
            elif state not in ("conflicted", "interrupted"):
                # Any interrupted intent is retained, even if Git advanced HEAD.
                state = "interrupted" if isinstance(error, OwnershipError) else "failed"
            evidence = self._evidence(root, directory, step or "setup", state)
            with coordinator._transaction():
                coordinator._owned()
                self.db.connection.execute(
                    "UPDATE integrations SET state=?,reason=? WHERE run_id=?",
                    (state, "integration_" + state, run_id),
                )
                if step is not None:
                    self.db.connection.execute(
                        "UPDATE integration_steps SET state=?,evidence_path=? WHERE id=?",
                        (state, evidence, step),
                    )
                coordinator._event("integration_stopped", state, datetime.now(UTC))
