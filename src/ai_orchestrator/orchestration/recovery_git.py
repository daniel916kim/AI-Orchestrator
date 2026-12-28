"""Read-only classification of interrupted integration; no acceptance or Git repair."""

import hashlib
import json
import os
import re
import stat
from pathlib import Path
from uuid import UUID

from ai_orchestrator.storage.paths import read_private_file, require_private
from ai_orchestrator.storage.repositories import Store

from .workspaces import git


def inspect_integration(store: Store, run_id: str) -> dict[str, object]:
    row = store.db.connection.execute(
        "SELECT * FROM integrations WHERE run_id=?", (run_id,)
    ).fetchone()
    if row is None:
        raise ValueError("integration record is missing")
    root = store.db.paths.root / "runs" / run_id / "integration" / "workspace"
    if Path(row["workspace_path"]) != root or not row["branch"].startswith(
        f"ai-orchestrator/integration/{run_id}/"
    ):
        raise ValueError("integration binding differs from owned workspace")
    for parent in reversed(root.relative_to(store.db.paths.root).parents):
        require_private(store.db.paths.root / parent, directory=True)
    require_private(root, directory=True)
    metadata = (root / ".git").lstat()
    if not stat.S_ISDIR(metadata.st_mode) or metadata.st_uid != os.getuid():
        raise ValueError("Git metadata is foreign or redirected")
    if Path(git(root, "rev-parse", "--show-toplevel").decode().strip()) != root:
        raise ValueError("Git worktree ownership differs")
    if Path(git(root, "rev-parse", "--absolute-git-dir").decode().strip()) != root / ".git":
        raise ValueError("Git metadata ownership differs")
    common = Path(
        git(root, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
    )
    if common != root / ".git":
        raise ValueError("Git common metadata ownership differs")
    branch = "refs/heads/" + row["branch"]
    if git(root, "symbolic-ref", "HEAD").decode().strip() != branch:
        raise ValueError("integration branch differs")
    head = git(root, "rev-parse", "--verify", branch).decode().strip()
    for commit in (row["base_commit"], row["checkpoint"]):
        if not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit):
            raise ValueError("invalid recorded commit")
        if (
            git(root, "rev-parse", "--verify", "--end-of-options", commit + "^{commit}")
            .decode()
            .strip()
            != commit
        ):
            raise ValueError("recorded integration commit is unavailable")
    steps: list[dict[str, object]] = []
    for step in store.db.connection.execute(
        "SELECT * FROM integration_steps WHERE run_id=? ORDER BY position LIMIT 65", (run_id,)
    ):
        previous, resulting = step["previous_checkpoint"], step["resulting_commit"]
        if any(
            not re.fullmatch(r"[0-9a-f]{40}|[0-9a-f]{64}", commit)
            for commit in (previous, resulting)
            if commit is not None
        ):
            raise ValueError("invalid recorded step commit")
        git(root, "cat-file", "-e", previous + "^{commit}")
        if resulting:
            recorded_parent = git(root, "rev-parse", "--verify", resulting + "^1").decode().strip()
            if recorded_parent != previous:
                raise ValueError("integration step ancestry differs")
        steps.append({"id": step["id"], "state": step["state"], "commit": resulting})
    if len(steps) > 64:
        raise ValueError("integration step inspection exceeds bound")
    status = git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all")
    diff = git(root, "diff", "--binary", "--no-ext-diff", "--no-textconv", "HEAD", "--")
    return {
        "classification": "recorded_checkpoint_retained"
        if head == row["checkpoint"]
        else "unrecorded_git_effects_require_review",
        "head": head,
        "checkpoint": row["checkpoint"],
        "tree": git(root, "rev-parse", "HEAD^{tree}").decode().strip(),
        "dirty": bool(status),
        "status_sha256": hashlib.sha256(status).hexdigest(),
        "tracked_diff_sha256": hashlib.sha256(diff).hexdigest(),
        "steps": steps,
        "validation": "incomplete_not_rerun",
    }


def inspect_workspace(store: Store, workspace_id: str) -> dict[str, object]:
    """Verify an attempt worktree against its database and private setup journal."""
    workspace = store.workspaces.get(UUID(workspace_id))
    owner = workspace.owner
    root = (
        store.db.paths.root
        / "runs"
        / str(owner.run_id)
        / "attempts"
        / str(owner.attempt_id)
        / "workspace"
    )
    if workspace.path != root or workspace.base_commit is None or workspace.branch is None:
        raise ValueError("workspace has no verifiable Git binding")
    # Same private, bounded, no-symlink reader as container evidence; never execute metadata.
    journal = json.loads(
        read_private_file(store.db.paths.root, root.parent / "metadata" / "setup.json")
    )
    expected = {
        "schema_version": 1,
        "status": "prepared",
        "run_id": str(owner.run_id),
        "task_id": str(owner.task_id),
        "attempt_id": str(owner.attempt_id),
        "workspace_id": str(workspace.id),
        "base_commit": workspace.base_commit,
        "branch": workspace.branch,
        "workspace": str(root),
    }
    if not isinstance(journal, dict) or any(
        journal.get(key) != value for key, value in expected.items()
    ):
        raise ValueError("workspace setup evidence differs")
    require_private(root, directory=True)
    metadata = (root / ".git").lstat()
    if metadata.st_uid != os.getuid():
        raise ValueError("workspace Git metadata is foreign")
    common = Path(
        git(root, "rev-parse", "--path-format=absolute", "--git-common-dir").decode().strip()
    )
    if journal.get("layout") == "portable_repository":
        if (
            not stat.S_ISDIR(metadata.st_mode)
            or common != root / ".git"
            or journal.get("git_directory_identity") != [metadata.st_dev, metadata.st_ino]
        ):
            raise ValueError("portable Git metadata identity differs")
    elif journal.get("layout") == "linked_worktree":
        if not stat.S_ISREG(metadata.st_mode):
            raise ValueError("linked worktree metadata was redirected")
        role = store.tasks.get(owner.task_id).role.value
        if role == "synthesis":
            submission = store.db.connection.execute(
                "SELECT i.workspace_path,s.checkpoint FROM integrations i "
                "JOIN run_syntheses s ON s.run_id=i.run_id WHERE i.run_id=?",
                (str(owner.run_id),),
            ).fetchone()
            if submission is None or submission[1] != workspace.base_commit:
                raise ValueError("synthesis checkpoint binding differs")
        else:
            submission = store.db.connection.execute(
                "SELECT repository FROM "
                + ("planning_runs" if role == "planner" else "run_submissions")
                + " WHERE run_id=?",
                (str(owner.run_id),),
            ).fetchone()
        if not submission or common != Path(submission[0]) / ".git":
            raise ValueError("source repository binding is unavailable or differs")
        if journal.get("source_repository") != submission[0]:
            raise ValueError("workspace source journal differs")
        # Verify the source's own worktree registry points back to this exact path.
        registry = git(root, "worktree", "list", "--porcelain", "-z")
        entries = registry.split(b"\0\0")
        if not any(b"worktree " + os.fsencode(root) in entry.split(b"\0") for entry in entries):
            raise ValueError("worktree is absent from the Git registry")
    else:
        raise ValueError("unknown workspace layout")
    if Path(git(root, "rev-parse", "--show-toplevel").decode().strip()) != root:
        raise ValueError("workspace Git root differs")
    branch = "refs/heads/" + workspace.branch
    if git(root, "symbolic-ref", "HEAD").decode().strip() != branch:
        raise ValueError("workspace branch differs")
    git(root, "cat-file", "-e", workspace.base_commit + "^{commit}")
    status = git(root, "status", "--porcelain=v1", "-z", "--untracked-files=all")
    diff = git(root, "diff", "--binary", "--no-ext-diff", "--no-textconv", "HEAD", "--")
    return {
        "classification": "owned_worktree_retained_effects_unaccepted",
        "head": git(root, "rev-parse", "--verify", branch).decode().strip(),
        "base_commit": workspace.base_commit,
        "dirty": bool(status),
        "status_sha256": hashlib.sha256(status).hexdigest(),
        "tracked_diff_sha256": hashlib.sha256(diff).hexdigest(),
        "artifacts": "retained_without_reacceptance",
    }
