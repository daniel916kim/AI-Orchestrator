"""Bounded, read-only change capture against the attempt's recorded Git base."""

import json
import os
import threading
import time
from dataclasses import asdict
from pathlib import Path

from ai_orchestrator.domain.models import Workspace
from ai_orchestrator.domain.validation import relative_path
from ai_orchestrator.storage.paths import require_private

from .artifacts import verify_file
from .submission import FINAL_MESSAGE, INPUT_DIRECTORY
from .workspaces import WorkspaceError, bounded_git, write_private_json


def capture_changes(
    workspace: Workspace,
    source: Path,
    directory: Path,
    cancel: threading.Event,
    deadline: float,
    *,
    patch_limit: int,
    file_limit: int,
    count_limit: int,
    portable: bool = False,
    complete_bundle: bool = False,
) -> dict[str, object]:
    review: dict[str, object] = {
        "complete": False,
        "base_commit": workspace.base_commit,
        "branch": workspace.branch,
        "workspace": str(workspace.path),
        "cleanup_confirmed": True,
        "limitations": ["Submodule working-directory contents are not exported."],
    }
    try:
        if workspace.base_commit is None or workspace.branch is None:
            raise WorkspaceError("review requires an owned Git branch and recorded base")

        def read(
            *args: str,
            limit: int = 1048576,
            config: tuple[str, ...] = (),
            codes: tuple[int, ...] = (0,),
        ) -> bytes:
            if cancel.is_set() or deadline <= time.monotonic():
                raise WorkspaceError("review cancelled or expired")
            return bounded_git(
                workspace.path,
                args,
                limit=limit,
                timeout=min(30, deadline - time.monotonic()),
                config=config,
                allowed_codes=codes,
                cancel=cancel,
            )

        if (
            Path(os.fsdecode(read("rev-parse", "--show-toplevel")).strip()).resolve()
            != workspace.path.resolve()
        ):
            raise WorkspaceError("Git worktree location changed")
        common = read("rev-parse", "--path-format=absolute", "--git-common-dir").strip()
        if portable:
            metadata = workspace.path.parent / "metadata" / "setup.json"
            require_private(metadata, directory=False)
            setup = json.loads(metadata.read_text())
            gitdir = workspace.path / ".git"
            if gitdir.is_symlink() or not gitdir.is_dir():
                raise WorkspaceError("portable Git directory changed")
            info = gitdir.stat()
            if (
                setup.get("layout") != "portable_repository"
                or setup.get("workspace_id") != str(workspace.id)
                or setup.get("base_commit") != workspace.base_commit
                or setup.get("git_directory_identity") != [info.st_dev, info.st_ino]
            ):
                raise WorkspaceError("portable Git ownership changed")
            expected = os.fsencode(gitdir.resolve())
        else:
            expected = bounded_git(
                source,
                ("rev-parse", "--path-format=absolute", "--git-common-dir"),
                timeout=min(30, max(0.001, deadline - time.monotonic())),
                cancel=cancel,
            ).strip()
        if (
            common != expected
            or read("symbolic-ref", "HEAD").decode().strip() != f"refs/heads/{workspace.branch}"
        ):
            raise WorkspaceError("Git workspace ownership or branch changed")
        if not complete_bundle:
            read("merge-base", "--is-ancestor", workspace.base_commit, "HEAD")
        filter_keys = read(
            "config", "--null", "--name-only", "--get-regexp", "^filter\\.", codes=(0, 1)
        ).split(b"\0")
        prefixes = {os.fsdecode(key).rsplit(".", 1)[0] for key in filter_keys if key}
        if len(prefixes) > 64:
            raise WorkspaceError("too many Git filter configurations")
        settings: list[str] = []
        for prefix in sorted(prefixes):
            for field, value in (
                ("clean", ""),
                ("smudge", ""),
                ("process", ""),
                ("required", "false"),
            ):
                settings.extend(("-c", f"{prefix}.{field}={value}"))
        # No external diff, text conversion, clean filters, hooks, or pager.
        patch = read(
            "diff",
            "--binary",
            "--no-color",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            "--no-ext-diff",
            "--no-textconv",
            "--ignore-submodules=all",
            workspace.base_commit,
            "--",
            ".",
            f":(exclude){INPUT_DIRECTORY}",
            f":(exclude){FINAL_MESSAGE}",
            limit=patch_limit,
            config=tuple(settings),
        )
        path = directory / "changes.patch"
        with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as output:
            output.write(patch)
        untracked = read("ls-files", "--others", "-z", "--", limit=1048576).split(b"\0")
        inventory: list[dict[str, object]] = []
        for raw in untracked:
            if not raw:
                continue
            if len(inventory) >= count_limit:
                raise WorkspaceError("untracked file inventory exceeds its limit")
            reference = os.fsdecode(raw)
            relative_path(reference, "untracked file")
            if Path(reference).parts[0] in (INPUT_DIRECTORY, FINAL_MESSAGE):
                continue
            candidate = workspace.path / reference
            if candidate.is_symlink():
                inventory.append(
                    {"path": reference, "kind": "symlink", "target": os.readlink(candidate)}
                )
            elif candidate.is_file():
                evidence = verify_file(
                    workspace.path, reference, None, cancel, deadline, file_limit
                )
                inventory.append({"kind": "file", **asdict(evidence)})
            else:
                inventory.append({"path": reference, "kind": "special-file-not-read"})
        write_private_json(directory / "untracked.json", {"files": inventory})
        if complete_bundle:
            from .bundles import capture_bundle

            review["bundle"] = capture_bundle(
                workspace.path,
                workspace.base_commit,
                directory,
                cancel,
                deadline,
                config=tuple(settings),
                patch_limit=patch_limit,
                file_limit=file_limit,
                count_limit=count_limit,
            )
            review["limitations"] = []
        review.update(
            complete=True,
            patch="changes.patch",
            inventory="untracked.json",
            git_filters_disabled=bool(prefixes),
            ignored_files_included=True,
        )
    except (OSError, ValueError) as error:
        review["reason"] = "review_capture_incomplete"
        review["cleanup_confirmed"] = (
            not isinstance(error, WorkspaceError) or not error.cleanup_uncertain
        )
    return review
