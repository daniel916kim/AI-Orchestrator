"""Private application paths; no workspace management or artifact cleanup."""

import os
import stat
from pathlib import Path

from ai_orchestrator.domain.validation import relative_path


def require_private(path: Path, *, directory: bool) -> None:
    info = path.lstat()
    expected = stat.S_ISDIR if directory else stat.S_ISREG
    if not expected(info.st_mode) or info.st_uid != os.getuid() or info.st_mode & 0o077:
        raise PermissionError(
            "application data must be owned by this user with private permissions"
        )


def private_directory(path: Path) -> None:
    missing: list[Path] = []
    parent = path
    while not parent.exists() and not parent.is_symlink():
        missing.append(parent)
        parent = parent.parent
    for directory in reversed(missing):
        try:
            directory.mkdir(mode=0o700)
        except FileExistsError:
            pass
        require_private(directory, directory=True)
    require_private(path, directory=True)


class DataPaths:
    def __init__(self, root: Path) -> None:
        self.root = root.resolve()

    def resolve(self, reference: str) -> Path:
        relative_path(reference, "data reference")
        candidate = (self.root / reference).resolve()
        if not candidate.is_relative_to(self.root):
            raise ValueError("data reference escapes the owned state directory")
        return candidate

    def directory(self, reference: str) -> Path:
        candidate = self.resolve(reference)
        private_directory(candidate)
        return candidate

    def artifact(self, workspace: Path, reference: str) -> Path:
        relative_path(reference, "artifact reference")
        root = workspace.resolve()
        candidate = (root / reference).resolve()
        if not root.is_relative_to(self.root) or not candidate.is_relative_to(root):
            raise ValueError("artifact reference escapes its owned workspace")
        return candidate
