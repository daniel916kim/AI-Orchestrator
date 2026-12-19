"""Bounded regular-file verification; no symlink traversal or client manifests."""

import hashlib
import os
import stat
import threading
import time
from dataclasses import dataclass
from pathlib import Path

from ai_orchestrator.domain.validation import relative_path

from .submission import ArtifactRule


@dataclass(frozen=True, slots=True)
class FileEvidence:
    path: str
    size: int
    sha256: str
    device: int
    inode: int
    modified_ns: int


def verify_file(
    root: Path,
    reference: str,
    rule: ArtifactRule | None,
    cancel: threading.Event,
    deadline: float,
    max_bytes: int,
) -> FileEvidence:
    relative_path(reference, "artifact reference")
    current = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parts = Path(reference).parts
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=current)
            os.close(current)
            current = child
        descriptor = os.open(parts[-1], os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=current)
    finally:
        os.close(current)
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        if not stat.S_ISREG(before.st_mode) or before.st_nlink != 1:
            raise ValueError("artifact must be a regular file without hard-link aliases")
        limit = min(rule.max_bytes, max_bytes) if rule is not None else max_bytes
        if before.st_size > limit:
            raise ValueError("artifact exceeds its declared byte limit")
        digest, size = hashlib.sha256(), 0
        expected = (
            rule.expected_text.encode("utf-8")
            if rule is not None and rule.expected_text is not None
            else None
        )
        matches = True
        while True:
            if cancel.is_set() or time.monotonic() >= deadline:
                raise TimeoutError("artifact verification cancelled or expired")
            chunk = stream.read(65536)
            if not chunk:
                break
            if size + len(chunk) > limit:
                raise ValueError("artifact grew beyond its declared byte limit")
            if expected is not None and chunk != expected[size : size + len(chunk)]:
                matches = False
            size += len(chunk)
            digest.update(chunk)
        after = os.fstat(stream.fileno())
        if (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
        ) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError("artifact changed during verification")
        if expected is not None and (not matches or size != len(expected)):
            raise ValueError("artifact does not match its declared UTF-8 contents")
        hex_digest = digest.hexdigest()
        if (
            rule is not None
            and rule.expected_sha256 is not None
            and hex_digest != rule.expected_sha256
        ):
            raise ValueError("artifact does not match its declared digest")
        return FileEvidence(
            reference, size, hex_digest, before.st_dev, before.st_ino, before.st_mtime_ns
        )
