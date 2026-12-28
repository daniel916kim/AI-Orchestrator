"""Private rotating transcript files with logical raw-byte offsets.

The bounded manifest is an observation, never authority to open arbitrary paths.
Readers tolerate concurrent eviction and interrupted writes by reporting gaps.
"""

import json
import os
import stat
from collections.abc import Iterator
from pathlib import Path
from typing import Any

MAX_SEGMENTS = 16
MANIFEST_LIMIT = 16384


def private_read(path: Path, offset: int = 0, length: int = MANIFEST_LIMIT) -> bytes:
    if path.parent.resolve() != path.parent:
        raise ValueError("transcript directory symlink rejected")
    directory_info = path.parent.stat()
    if directory_info.st_uid != os.getuid() or directory_info.st_mode & 0o077:
        raise ValueError("unsafe transcript directory")
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    try:
        info = os.fstat(fd)
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
            or info.st_nlink != 1
        ):
            raise ValueError("unsafe transcript file")
        return os.pread(fd, length, offset)
    finally:
        os.close(fd)


def manifest(directory: Path) -> dict[str, Any]:
    data = json.loads(private_read(directory / "retention.json", length=MANIFEST_LIMIT + 1))
    if (
        not isinstance(data, dict)
        or data.get("version") != 1
        or not isinstance(data.get("segments"), list)
        or len(data["segments"]) > MAX_SEGMENTS
    ):
        raise ValueError("invalid retention manifest")
    for key in ("cap_bytes", "total_raw_bytes", "retained_bytes", "rotations"):
        if type(data.get(key)) is not int or data[key] < 0:
            raise ValueError("invalid retention counters")
    if type(data.get("closed")) is not bool or type(data.get("capture_failed")) is not bool:
        raise ValueError("invalid retention state")
    if data["retained_bytes"] > data["cap_bytes"]:
        raise ValueError("retention budget exceeded")
    previous = 0
    identity = -1
    retained = 0
    for segment in data["segments"]:
        for key in ("id", "start", "raw_bytes", "display_bytes"):
            if type(segment[key]) is not int or segment[key] < 0:
                raise ValueError("invalid transcript range")
        if segment["start"] < previous or segment["id"] <= identity:
            raise ValueError("unordered transcript ranges")
        previous = segment["start"] + segment["raw_bytes"]
        identity = segment["id"]
        retained += segment["raw_bytes"] + segment["display_bytes"]
    if previous > data["total_raw_bytes"] or retained != data["retained_bytes"]:
        raise ValueError("inconsistent retention manifest")
    return data


def names(identity: int) -> tuple[str, str]:
    return (
        ("raw.bin", "display.txt")
        if identity == 0
        else (f"raw-{identity}.bin", f"display-{identity}.txt")
    )


class Retention:
    def __init__(self, directory: Path, cap: int) -> None:
        self.directory = directory
        self.cap = cap
        self.target = max(1, cap // MAX_SEGMENTS)
        self.segments: list[dict[str, int]] = []
        self.total = 0
        self.rotations = 0
        self.failure = False
        self.next_id = 0
        self.closed = False
        self.commit()

    def commit(self) -> None:
        payload = json.dumps(
            {
                "version": 1,
                "cap_bytes": self.cap,
                "total_raw_bytes": self.total,
                "retained_bytes": sum(s["raw_bytes"] + s["display_bytes"] for s in self.segments),
                "rotations": self.rotations,
                "dropped_raw_bytes": self.total - sum(s["raw_bytes"] for s in self.segments),
                "truncated": self.total > sum(s["raw_bytes"] for s in self.segments),
                "capture_failed": self.failure,
                "closed": self.closed,
                "segments": self.segments,
            }
        ).encode()
        if len(payload) > MANIFEST_LIMIT:
            raise OSError("retention manifest exceeds metadata budget")
        temporary = self.directory / "retention.tmp"
        fd = os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_TRUNC | os.O_NOFOLLOW, 0o600)
        with os.fdopen(fd, "wb") as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(temporary, self.directory / "retention.json")
        fd = os.open(self.directory, os.O_RDONLY)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)

    def _evict(self) -> None:
        segment = self.segments.pop(0)
        for name in names(segment["id"]):
            (self.directory / name).unlink()
        self.rotations += 1

    def append(self, raw: bytes, display: str) -> None:
        start = self.total
        self.total += len(raw)
        if self.failure:
            return
        try:
            rendered = display.encode("utf-8")
            # Retain a suffix even when one read exceeds a tiny budget. Decoding
            # starts after an explicit raw gap, so split leading UTF-8 becomes
            # a visible replacement rather than fabricated continuity.
            if len(raw) + len(rendered) > self.cap:
                raw = raw[-min(len(raw), self.cap // 2) :] if self.cap >= 2 else b""
                while raw:
                    text = raw.decode("utf-8", "replace")
                    rendered = "".join(
                        c if c == "\n" or c.isprintable() else ascii(c)[1:-1] for c in text
                    ).encode("utf-8")
                    if len(raw) + len(rendered) <= self.cap:
                        break
                    raw = raw[1:]
                if not raw:
                    rendered = b""
                start = self.total - len(raw)
                while self.segments:
                    self._evict()
                if not raw:
                    self.commit()
                    return
            size = len(raw) + len(rendered)
            new = not self.segments or (
                self.segments[-1]["raw_bytes"] + self.segments[-1]["display_bytes"] + size
                > self.target
            )
            while self.segments and (
                sum(s["raw_bytes"] + s["display_bytes"] for s in self.segments) + size > self.cap
                or (new and len(self.segments) >= MAX_SEGMENTS)
            ):
                self._evict()
            if not self.segments or new:
                self.segments.append(
                    {"id": self.next_id, "start": start, "raw_bytes": 0, "display_bytes": 0}
                )
                self.next_id += 1
            segment = self.segments[-1]
            for name, content, field in zip(
                names(segment["id"]), (raw, rendered), ("raw_bytes", "display_bytes"), strict=True
            ):
                flags = os.O_WRONLY | os.O_CREAT | os.O_APPEND | os.O_NOFOLLOW
                fd = os.open(self.directory / name, flags, 0o600)
                with os.fdopen(fd, "ab") as stream:
                    stream.write(content)
                    stream.flush()
                    os.fsync(stream.fileno())
                segment[field] += len(content)
            self.commit()
        except OSError:
            self.failure = True
            # Best effort only; a stale manifest is explicitly incomplete on read.
            try:
                self.commit()
            except OSError:
                pass

    def close(self) -> None:
        self.closed = True
        if not self.failure:
            try:
                self.commit()
            except OSError:
                self.failure = True


def spans(directory: Path, offset: int, length: int) -> Iterator[bytes | None]:
    """Yield bounded bytes or None for a missing range, including legacy files."""
    end = offset + length
    try:
        saved = manifest(directory)
    except FileNotFoundError:
        saved = None
    except (OSError, ValueError, KeyError, TypeError):
        yield None
        return
    segments = saved["segments"] if saved else [{"id": 0, "start": 0, "raw_bytes": end}]
    for segment in segments:
        start = max(offset, segment["start"])
        stop = min(end, segment["start"] + segment["raw_bytes"])
        if stop <= start:
            continue
        if start > offset:
            yield None
        offset = start
        while offset < stop:
            try:
                chunk = private_read(
                    directory / names(segment["id"])[0],
                    offset - segment["start"],
                    min(65536, stop - offset),
                )
            except (OSError, ValueError):
                chunk = b""
            if not chunk:
                yield None
                offset = stop
                break
            yield chunk
            offset += len(chunk)
    if offset < end:
        yield None


def retention_snapshot(directory: Path) -> dict[str, Any]:
    """Bounded read-only evidence; an open manifest cannot prove a clean close."""
    try:
        saved = manifest(directory)
        incomplete = False
        for segment in saved["segments"]:
            for name, field in zip(
                names(segment["id"]), ("raw_bytes", "display_bytes"), strict=True
            ):
                # A crash between file and manifest writes leaves a mismatch.
                fd = os.open(directory / name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
                try:
                    info = os.fstat(fd)
                    if (
                        not stat.S_ISREG(info.st_mode)
                        or info.st_uid != os.getuid()
                        or info.st_mode & 0o077
                        or info.st_nlink != 1
                        or info.st_size != segment[field]
                    ):
                        incomplete = True
                finally:
                    os.close(fd)
        return {
            **saved,
            "status": "incomplete"
            if incomplete or saved["capture_failed"]
            else ("closed" if saved["closed"] else "open_or_interrupted"),
        }
    except FileNotFoundError:
        return {
            "status": "incomplete"
            if (directory / "retention.json").exists()
            else "legacy_or_unavailable"
        }
    except (OSError, ValueError, KeyError, TypeError):
        return {"status": "incomplete"}


def read_complete(directory: Path, limit: int) -> bytes:
    """Read a bounded complete capture for compatibility probes; never join gaps."""
    try:
        saved = manifest(directory)
    except FileNotFoundError:
        raw = private_read(directory / "raw.bin", length=limit + 1)
        if len(raw) > limit:
            raise ValueError("capture exceeds probe budget") from None
        return raw
    if saved["capture_failed"] or not saved["closed"] or saved["total_raw_bytes"] > limit:
        raise ValueError("probe capture is incomplete")
    chunks = []
    for chunk in spans(directory, 0, saved["total_raw_bytes"]):
        if chunk is None:
            raise ValueError("probe capture contains a gap")
        chunks.append(chunk)
    return b"".join(chunks)
