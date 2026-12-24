"""Owned worktree setup from a committed snapshot; never clean user changes."""

import json
import os
import selectors
import subprocess
import threading
import time
from dataclasses import dataclass, replace
from pathlib import Path
from uuid import UUID, uuid4

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import AttemptRef, Workspace
from ai_orchestrator.storage.paths import DataPaths, require_private


class WorkspaceError(ValueError):
    """Git setup failed; raw client/configuration output is not exposed."""

    def __init__(self, message: str, *, cleanup_uncertain: bool = False) -> None:
        super().__init__(message)
        self.cleanup_uncertain = cleanup_uncertain


def git(repository: Path, *arguments: str) -> bytes:
    return bounded_git(repository, arguments)


def bounded_git(
    repository: Path,
    arguments: tuple[str, ...],
    *,
    limit: int = 8 * 1024 * 1024,
    timeout: float = 30,
    config: tuple[str, ...] = (),
    allowed_codes: tuple[int, ...] = (0,),
    index_file: Path | None = None,
    isolated_config: bool = False,
    cancel: threading.Event | None = None,
) -> bytes:
    """Run explicit local Git operations without hooks or inherited Git overrides."""
    if timeout <= 0 or (cancel is not None and cancel.is_set()):
        raise WorkspaceError("Git operation cancelled or expired before launch")
    environment = {key: value for key, value in os.environ.items() if not key.startswith("GIT_")}
    environment.update(GIT_TERMINAL_PROMPT="0", GIT_OPTIONAL_LOCKS="0")
    if index_file is not None:
        environment["GIT_INDEX_FILE"] = str(index_file)
    if isolated_config:
        environment.update(GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL="/dev/null")
    try:
        process = subprocess.Popen(
            [
                "git",
                "-c",
                "core.hooksPath=/dev/null",
                "-c",
                "core.fsmonitor=false",
                "-c",
                "gc.auto=0",
                "-c",
                "maintenance.auto=false",
                "--no-pager",
                "--no-replace-objects",
                *config,
                "-C",
                str(repository),
                *arguments,
            ],
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            env=environment,
        )
    except OSError:
        raise WorkspaceError("Git operation failed or exceeded its setup deadline") from None
    assert process.stdout is not None
    data = bytearray()
    deadline = time.monotonic() + timeout
    try:
        with selectors.DefaultSelector() as selector:
            selector.register(process.stdout, selectors.EVENT_READ)
            while selector.get_map():
                if cancel is not None and cancel.is_set():
                    raise WorkspaceError("Git operation cancelled")
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    raise WorkspaceError("Git operation exceeded its deadline")
                for key, _ in selector.select(min(remaining, 0.1)):
                    chunk = os.read(key.fd, 65536)
                    if not chunk:
                        selector.unregister(key.fd)
                    elif len(data) + len(chunk) > limit:
                        raise WorkspaceError("Git output exceeded its configured limit")
                    else:
                        data.extend(chunk)
        while process.poll() is None:
            if cancel is not None and cancel.is_set():
                raise WorkspaceError("Git operation cancelled")
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                raise WorkspaceError("Git operation exceeded its deadline")
            try:
                process.wait(timeout=min(0.1, remaining))
            except subprocess.TimeoutExpired:
                pass
        code = process.returncode
        if code not in allowed_codes:
            raise WorkspaceError("Git operation failed")
        return bytes(data)
    except subprocess.TimeoutExpired:
        raise WorkspaceError("Git operation exceeded its deadline") from None
    finally:
        forced = process.poll() is None
        if forced:
            process.kill()  # This unreaped direct Popen child owns its PID.
        process.stdout.close()
        try:
            process.wait(timeout=2)
        except subprocess.TimeoutExpired:
            raise WorkspaceError(
                "Git cleanup could not be confirmed", cleanup_uncertain=True
            ) from None
        if forced:
            # Git can invoke helpers. Reaping its direct child after interruption
            # cannot prove those helpers absent; preserve the ownership fence.
            raise WorkspaceError(
                "Interrupted Git helper cleanup is uncertain", cleanup_uncertain=True
            )


@dataclass(frozen=True, slots=True)
class RepositorySnapshot:
    repository: Path
    commit: str
    source_dirty: bool


def inspect_repository(repository: Path, revision: str) -> RepositorySnapshot:
    v.text(revision, "base revision")
    if revision.startswith("-"):
        raise WorkspaceError("base revision cannot be an option")
    if not repository.is_absolute() or not repository.is_dir():
        raise WorkspaceError("repository must be an existing absolute Git worktree root")
    root = repository.resolve()
    top = Path(os.fsdecode(git(root, "rev-parse", "--show-toplevel")).rstrip("\n")).resolve()
    if top != root:
        raise WorkspaceError("repository must name the Git worktree root")
    commit = git(root, "rev-parse", "--verify", "--end-of-options", revision + "^{commit}")
    object_id = commit.decode("ascii").strip()
    if len(object_id) not in (40, 64) or any(c not in "0123456789abcdef" for c in object_id):
        raise WorkspaceError("base revision did not resolve to a full commit ID")
    dirty = bool(git(root, "status", "--porcelain=v1", "-z", "--untracked-files=normal"))
    return RepositorySnapshot(root, object_id, dirty)


def write_private_json(path: Path, value: object) -> None:
    """Atomically replace an owned metadata file without following its old target."""
    require_private(path.parent, directory=True)
    temporary = path.with_name(f".{path.name}.{uuid4()}.tmp")
    try:
        with os.fdopen(
            os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8"
        ) as stream:
            json.dump(value, stream, ensure_ascii=False, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, path)
    finally:
        temporary.unlink(missing_ok=True)


@dataclass(frozen=True, slots=True)
class WorkspaceSetup:
    workspace: Workspace
    metadata: Path
    snapshot: RepositorySnapshot
    directory_identity: tuple[int, int]
    portable: bool = False
    git_directory_identity: tuple[int, int] | None = None

    def record(self, status: str) -> None:
        write_private_json(
            self.metadata / "setup.json",
            {
                "schema_version": 1,
                "status": status,
                "run_id": str(self.workspace.owner.run_id),
                "task_id": str(self.workspace.owner.task_id),
                "attempt_id": str(self.workspace.owner.attempt_id),
                "workspace_id": str(self.workspace.id),
                "source_repository": str(self.snapshot.repository),
                "base_commit": self.workspace.base_commit,
                "branch": self.workspace.branch,
                "workspace": str(self.workspace.path),
                "source_dirty": self.snapshot.source_dirty,
                "source_changes_excluded": True,
                "layout": "portable_repository" if self.portable else "linked_worktree",
                "git_directory_identity": self.git_directory_identity,
            },
        )

    def fail(self) -> None:
        """Quarantine partial setup; remove only our unchanged, still-empty directory."""
        try:
            self.record("failed")
        except OSError:
            # A disk/permission failure may prevent the journal update. The
            # original preparation error and rolled-back DB remain authoritative.
            pass
        try:
            info = self.workspace.path.lstat()
            if (info.st_dev, info.st_ino) == self.directory_identity:
                require_private(self.workspace.path, directory=True)
                self.workspace.path.rmdir()
        except OSError:
            pass  # Nonempty worktrees and their branches are retained as evidence.


def create_workspace(
    paths: DataPaths,
    snapshot: RepositorySnapshot,
    owner: AttemptRef,
    workspace_id: UUID,
    *,
    portable: bool = False,
) -> WorkspaceSetup:
    parent = paths.directory(f"runs/{owner.run_id}/attempts")
    attempt_directory = parent / str(owner.attempt_id)
    attempt_directory.mkdir(mode=0o700)  # Never reuse an existing attempt directory.
    metadata = attempt_directory / "metadata"
    metadata.mkdir(mode=0o700)
    directory = attempt_directory / "workspace"
    directory.mkdir(mode=0o700)
    info = directory.stat()
    workspace = Workspace(
        workspace_id,
        owner,
        directory,
        snapshot.commit,
        f"ai-orchestrator/{owner.run_id}/{owner.attempt_id}",
    )
    setup = WorkspaceSetup(workspace, metadata, snapshot, (info.st_dev, info.st_ino), portable)
    try:
        setup.record("preparing")
        assert workspace.branch is not None
        if portable:
            # Linked worktrees contain an absolute host gitdir reference. A
            # container mounts only this workspace, so give it independent
            # metadata/objects without copying source configuration or dirt.
            git(directory, "init", "--quiet", "--template=")
            bounded_git(
                directory,
                (
                    "fetch",
                    "--quiet",
                    "--depth=1",
                    "--no-tags",
                    "--no-recurse-submodules",
                    "--no-write-fetch-head",
                    "--",
                    str(snapshot.repository),
                    snapshot.commit,
                ),
                config=("-c", "protocol.file.allow=always"),
            )
            git(directory, "checkout", "--quiet", "-b", workspace.branch, snapshot.commit)
        else:
            git(
                snapshot.repository,
                "worktree",
                "add",
                "-b",
                workspace.branch,
                "--",
                str(directory),
                snapshot.commit,
            )
        if git(directory, "rev-parse", "HEAD").decode("ascii").strip() != snapshot.commit:
            raise WorkspaceError("created worktree does not match its recorded base")
        if portable:
            identity = (directory / ".git").stat()
            setup = replace(setup, git_directory_identity=(identity.st_dev, identity.st_ino))
    except BaseException:
        setup.fail()
        raise
    return setup


def instruction_files(workspace: Path) -> tuple[str, ...]:
    """Reference instructions in the selected snapshot, without copying source dirt."""
    output = git(workspace, "ls-files", "-z", "--", "AGENTS.md", "**/AGENTS.md")
    references = tuple(os.fsdecode(name) for name in output.split(b"\x00") if name)
    for reference in references:
        v.relative_path(reference, "workspace instruction")
        candidate = workspace / reference
        if candidate.is_symlink() or not candidate.resolve().is_relative_to(workspace.resolve()):
            raise WorkspaceError("workspace instructions cannot escape through symlinks")
    return references
