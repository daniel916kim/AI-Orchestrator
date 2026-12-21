"""Complete, bounded Git patches backed by private content manifests."""

import hashlib
import os
import stat
import threading
import time
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.domain.validation import relative_path

from .artifacts import FileEvidence, verify_file
from .handoffs import verified_bytes
from .submission import FINAL_MESSAGE, INPUT_DIRECTORY
from .workspaces import WorkspaceError, bounded_git, write_private_json


def digest(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def safe_path(reference: str) -> None:
    relative_path(reference, "bundle path")
    if any(part.lower() == ".git" for part in Path(reference).parts):
        raise ValueError("Git metadata cannot be exported")
    if Path(reference).parts[0] in (FINAL_MESSAGE, INPUT_DIRECTORY):
        raise ValueError("runtime paths cannot be exported")


def capture_bundle(
    root: Path,
    base: str,
    directory: Path,
    cancel: threading.Event,
    deadline: float,
    *,
    config: tuple[str, ...],
    patch_limit: int,
    file_limit: int,
    count_limit: int,
) -> str:
    """Use a private index: worker HEAD and index cannot select the export base."""
    index = directory / f"index-{uuid4()}"

    def git(*args: str, limit: int = 1048576) -> bytes:
        if cancel.is_set() or time.monotonic() >= deadline:
            raise WorkspaceError("bundle capture cancelled or expired")
        return bounded_git(
            root,
            args,
            index_file=index,
            config=(*config, "-c", "core.filemode=true"),
            timeout=min(30, deadline - time.monotonic()),
            limit=limit,
        )

    try:
        # The private index describes final files, but must not hide unsupported
        # gitlinks staged/committed by the worker (including empty submodule dirs).
        worker_diff = bounded_git(
            root,
            ("diff", "--cached", "--raw", "--no-abbrev", "--no-renames", "-z", base),
            config=config,
            timeout=min(30, max(0.001, deadline - time.monotonic())),
        ).split(b"\0")
        for header in worker_diff[::2]:
            if header and any(mode in (b":160000", b"160000") for mode in header.split()[:2]):
                raise ValueError("submodule changes are unsupported")
        # Inspect ignored files too. Git otherwise silently skips FIFOs and sockets.
        walked = 0
        for parent, dirs, files in os.walk(root, followlinks=False):
            if cancel.is_set() or time.monotonic() >= deadline:
                raise WorkspaceError("bundle inspection cancelled or expired")
            for name in dirs[:] + files:
                path = Path(parent) / name
                reference = path.relative_to(root).as_posix()
                if Path(reference).parts[0] in (".git", FINAL_MESSAGE, INPUT_DIRECTORY):
                    if name in dirs:
                        dirs.remove(name)
                    continue
                walked += 1
                if walked > 100000:
                    raise ValueError("workspace inspection limit exceeded")
                mode = path.lstat().st_mode
                if not (stat.S_ISREG(mode) or stat.S_ISDIR(mode) or stat.S_ISLNK(mode)):
                    raise ValueError("special files cannot be exported")
        git("read-tree", base)
        paths = set(
            git(
                "diff", "--name-only", "-z", "--no-renames", "--ignore-submodules=none", base, "--"
            ).split(b"\0")
        ) | set(git("ls-files", "--others", "-z", "--").split(b"\0"))
        references = []
        evidence_by_path: dict[str, FileEvidence] = {}
        total = 0
        for raw in sorted(paths):
            if not raw:
                continue
            reference = os.fsdecode(raw)
            if Path(reference).parts[0] in (FINAL_MESSAGE, INPUT_DIRECTORY):
                continue
            safe_path(reference)
            references.append(reference)
            if len(references) > count_limit:
                raise ValueError("bundle file count limit exceeded")
            candidate = root / reference
            if candidate.exists() or candidate.is_symlink():
                info = candidate.lstat()
                if not stat.S_ISREG(info.st_mode):
                    raise ValueError("symlink, directory or submodule changes are unsupported")
                if info.st_size > file_limit:
                    raise ValueError("bundle file exceeds limit")
                # Also verifies ancestor containment and stable regular-file identity.
                evidence = verify_file(root, reference, None, cancel, deadline, file_limit)
                verified_bytes(root, reference, evidence.size, evidence.sha256)
                evidence_by_path[reference] = evidence
                total += evidence.size
                if total > patch_limit:
                    raise ValueError("bundle aggregate limit exceeded")
        for reference in references:
            git("add", "--force", "--all", "--", reference)
        raw_diff = git("diff", "--cached", "--raw", "--no-abbrev", "--no-renames", "-z", base)
        records = raw_diff.split(b"\0")
        inventory: list[dict[str, object]] = []
        for offset in range(0, len(records) - 1, 2):
            header, raw_path = records[offset : offset + 2]
            old_mode, new_mode, old_oid, new_oid, status = header.decode("ascii").split()
            old_mode = old_mode.removeprefix(":")
            if old_mode not in ("000000", "100644", "100755") or new_mode not in (
                "000000",
                "100644",
                "100755",
            ):
                raise ValueError("symlink and submodule changes are unsupported")
            reference = os.fsdecode(raw_path)
            safe_path(reference)
            data = b"" if new_mode == "000000" else git("show", f":{reference}", limit=file_limit)
            if new_mode != "000000" and (
                reference not in evidence_by_path
                or digest(data) != evidence_by_path[reference].sha256
            ):
                raise ValueError("file changed or Git attributes transformed bundle bytes")
            inventory.append(
                {
                    "path": reference,
                    "old_mode": old_mode,
                    "new_mode": new_mode,
                    "old_oid": old_oid,
                    "new_oid": new_oid,
                    "status": status,
                    "size": len(data),
                    "sha256": digest(data),
                }
            )
        patch = git(
            "diff",
            "--cached",
            "--binary",
            "--full-index",
            "--no-renames",
            "--no-ext-diff",
            "--no-textconv",
            "--src-prefix=a/",
            "--dst-prefix=b/",
            base,
            "--",
            limit=patch_limit,
        )
        patch_path = directory / "bundle.patch"
        with patch_path.open("xb") as output:
            os.chmod(patch_path, 0o600)
            output.write(patch)
            output.flush()
            os.fsync(output.fileno())
        patch_path.chmod(0o400)
        write_private_json(
            directory / "bundle.json",
            {
                "schema_version": 1,
                "complete": True,
                "base_commit": base,
                "patch": "bundle.patch",
                "patch_size": len(patch),
                "patch_sha256": digest(patch),
                "files": inventory,
            },
        )
        (directory / "bundle.json").chmod(0o400)
        return "bundle.json"
    finally:
        index.unlink(missing_ok=True)
        index.with_name(index.name + ".lock").unlink(missing_ok=True)
