"""Shared POSIX PTY transport and bounded transcript capture; no client parsing."""

import codecs
import errno
import fcntl
import io
import json
import math
import os
import select
import selectors
import signal
import struct
import subprocess
import termios
import time
from collections.abc import Callable
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import BinaryIO, Self, TextIO

from ai_orchestrator.adapters.base import Invocation, validate_environment
from ai_orchestrator.config import DEFAULT_LIMITS
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import ProcessIdentity, TerminalSize

from .process import OwnedProcessGroup
from .transcripts import Retention


class PtyTimeout(TimeoutError):
    """The wall-clock deadline expired; no completion is inferred."""


def safe_display(text: str) -> str:
    """Escape terminal controls, including ESC, CR, C1 and Unicode format controls."""
    return "".join(
        char if char == "\n" or char.isprintable() else ascii(char)[1:-1] for char in text
    )


@dataclass(frozen=True)
class PtyConfig:
    executable: Path
    arguments: tuple[str, ...]
    cwd: Path
    output_dir: Path
    rows: int = 24
    columns: int = 80
    timeout: float = 60
    grace: float = 1.5
    transcript_cap: int = DEFAULT_LIMITS.transcript_bytes_per_session
    environment: tuple[tuple[str, str], ...] = ()

    rotating: bool = True

    def validate(self) -> None:
        validate_environment(self.environment)
        if type(self.rotating) is not bool:
            raise ValueError("rotating must be boolean")
        if (
            not isinstance(self.executable, Path)
            or not isinstance(self.cwd, Path)
            or not isinstance(self.output_dir, Path)
        ):
            raise ValueError("executable, cwd, and output directory must be Paths")
        if not isinstance(self.arguments, tuple):
            raise ValueError("arguments must be a tuple")
        for argument in self.arguments:
            v.text(argument, "argument", empty=True)
        TerminalSize(self.rows, self.columns)
        v.integer(self.transcript_cap, "transcript cap", minimum=0)
        for name, value in (("timeout", self.timeout), ("grace", self.grace)):
            v.number(value, name)
        if not self.executable.is_absolute() or not os.access(self.executable, os.X_OK):
            raise ValueError("executable must be an absolute executable path")
        if not self.executable.is_file() or not self.cwd.is_dir():
            raise ValueError("executable must be a file and cwd an existing directory")
        if any(not math.isfinite(value) or value <= 0 for value in (self.timeout, self.grace)):
            raise ValueError("timeout and grace must be finite and positive")

    @classmethod
    def from_invocation(
        cls,
        invocation: Invocation,
        output_dir: Path,
        *,
        timeout: float = 60,
        grace: float = 1.5,
        transcript_cap: int = DEFAULT_LIMITS.transcript_bytes_per_session,
    ) -> "PtyConfig":
        return cls(
            invocation.executable,
            invocation.arguments,
            invocation.cwd,
            output_dir,
            invocation.size.rows,
            invocation.size.columns,
            timeout,
            grace,
            transcript_cap,
            invocation.environment,
        )


class PtyTransport:
    """Synchronous PTY transport; callers must pump output continuously.

    No client protocol is interpreted here. An unreaped Popen anchor and verified
    session/group identity establish live ownership, rather than a saved PID.
    on_output receives every raw chunk, including cleanup reads and bytes beyond
    the capture cap. Observers run synchronously and must not block or send input
    reentrantly; queue observations and handle control writes after pump returns.
    """

    def __init__(
        self, config: PtyConfig, *, on_output: Callable[[bytes], None] | None = None
    ) -> None:
        config.validate()
        self.config = config
        self.on_output = on_output
        self.master = -1
        self.status_fd = -1
        self.control_fd = -1
        self.process: subprocess.Popen[bytes] | None = None
        self.owned_group: OwnedProcessGroup | None = None
        self.selector = selectors.DefaultSelector()
        self.retention: Retention | None = None
        self.capture_failed = False
        self.metadata_bytes = 0
        self.raw: BinaryIO | None = None
        self.display: TextIO | None = None
        self.history: TextIO | None = None
        self.events: list[dict[str, object]] = []
        self.returncode: int | None = None
        self.client_pid: int | None = None
        self.launch_failed = False
        self.anchor_ready = False
        self.closed = False
        self.output_eof = False
        self.last_display = ""
        self.captured = 0
        self.capture_decoder = codecs.getincrementaldecoder("utf-8")("replace")
        self.total_output = 0
        self.truncated = False
        self.decoder = codecs.getincrementaldecoder("utf-8")("replace")
        self.status_buffer = bytearray()
        self.started = time.monotonic()
        self.deadline = self.started + config.timeout

    def event(self, name: str, **fields: object) -> None:
        record = {
            "seq": len(self.events) + 1,
            "time": datetime.now(UTC).isoformat(),
            "event": name,
            **fields,
        }
        encoded = json.dumps(record) + "\n"
        # Auxiliary metadata is separate from authoritative SQLite control records.
        if len(self.events) >= 4096 or self.metadata_bytes + len(encoded) > 1024 * 1024:
            return
        self.events.append(record)
        self.metadata_bytes += len(encoded)
        if self.history is not None:
            self.history.write(encoded)
            self.history.flush()

    def __enter__(self) -> Self:
        try:
            # A fresh private directory avoids following or overwriting existing logs.
            self.config.output_dir.mkdir(mode=0o700)
            for name, attribute in (
                ("raw.bin", "raw"),
                ("display.txt", "display"),
                ("events.jsonl", "history"),
            ):
                if self.config.rotating and attribute in ("raw", "display"):
                    # Lifetime markers only: keeping evicted files open would
                    # retain their disk blocks beyond the on-disk byte budget.
                    setattr(self, attribute, io.BytesIO() if attribute == "raw" else io.StringIO())
                    continue
                fd = os.open(
                    self.config.output_dir / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                )
                stream = (
                    os.fdopen(fd, "wb")
                    if attribute == "raw"
                    else os.fdopen(fd, "w", encoding="utf-8")
                )
                setattr(self, attribute, stream)
            if self.config.rotating:
                self.retention = Retention(self.config.output_dir, self.config.transcript_cap)
            self._launch()
            return self
        except BaseException:
            self.close()
            raise

    def _launch(self) -> None:
        master, slave = os.openpty()
        self.master = master
        status_write = control_read = -1
        try:
            settings = termios.tcgetattr(slave)
            settings[1] &= ~termios.OPOST
            settings[3] &= ~(termios.ECHO | termios.ECHONL)
            termios.tcsetattr(slave, termios.TCSANOW, settings)
            self._resize(slave, self.config.rows, self.config.columns)
            self.status_fd, status_write = os.pipe()
            control_read, self.control_fd = os.pipe()
            self.owned_group = OwnedProcessGroup.launch(
                self.config.executable,
                self.config.arguments,
                self.config.cwd,
                terminal_fd=slave,
                status_fd=status_write,
                control_fd=control_read,
                environment=self.config.environment,
            )
            self.process = self.owned_group.anchor
            os.set_blocking(master, False)
            os.set_blocking(self.status_fd, False)
            self.selector.register(master, selectors.EVENT_READ, "output")
            self.selector.register(self.status_fd, selectors.EVENT_READ, "status")
            self.event(
                "pty_started",
                anchor_pid=self.process.pid,
                rows=self.config.rows,
                columns=self.config.columns,
            )
        finally:
            os.close(slave)
            for fd in (status_write, control_read):
                if fd >= 0:
                    os.close(fd)

    @staticmethod
    def _resize(fd: int, rows: int, columns: int) -> None:
        fcntl.ioctl(fd, termios.TIOCSWINSZ, struct.pack("HHHH", rows, columns, 0, 0))

    def resize(self, rows: int, columns: int) -> None:
        TerminalSize(rows, columns)
        self._resize(self.master, rows, columns)
        self.event("terminal_resized", rows=rows, columns=columns)

    def _capture(self, data: bytes) -> None:
        self.total_output += len(data)
        self.last_display = safe_display(self.decoder.decode(data))
        assert self.raw is not None and self.display is not None
        if self.retention is not None:
            self.retention.append(data, self.last_display)
            self.captured = self.total_output
            self.capture_failed = self.retention.failure
            lost = self.retention.rotations > 0 or (
                sum(s["raw_bytes"] for s in self.retention.segments) < self.total_output
            )
        else:
            # Checks retain a bounded prefix and a stable display.txt reference.
            remaining = max(0, self.config.transcript_cap - self.captured)
            kept = b"" if self.capture_failed else data[: remaining // 12]
            rendered = safe_display(self.capture_decoder.decode(kept))
            try:
                self.raw.write(kept)
                self.display.write(rendered)
                self.raw.flush()
                self.display.flush()
                self.captured += len(kept) + len(rendered.encode("utf-8"))
            except OSError:
                self.capture_failed = True
            lost = len(kept) < len(data)
        if (lost or self.capture_failed) and not self.truncated:
            self.truncated = True
            self.event("output_truncated", cap=self.config.transcript_cap)

    def pump(self, timeout: float = 0.1, *, cleanup: bool = False) -> bytes:
        """Drain a bounded read; return raw bytes for test consumers, never replay."""
        self.last_display = ""
        if self.closed and not cleanup:
            raise ValueError("transport is closed")
        if not cleanup:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                self.event("deadline_exceeded")
                raise PtyTimeout("PTY execution deadline exceeded")
            timeout = min(timeout, remaining)
        output = bytearray()
        for key, _ in self.selector.select(max(0, timeout)):
            try:
                data = os.read(key.fd, 4096)
            except BlockingIOError:
                continue
            except OSError as error:
                if error.errno != errno.EIO or key.data != "output":
                    raise
                data = b""  # Linux PTY hangup; macOS may return EOF instead.
            if not data:
                if key.data == "output":
                    self.output_eof = True
                self.selector.unregister(key.fd)
                continue
            if key.data == "output":
                output.extend(data)
                if self.on_output is not None:
                    self.on_output(data)
                self._capture(data)
            else:
                self.status_buffer.extend(data)
                while b"\n" in self.status_buffer:
                    line, _, rest = self.status_buffer.partition(b"\n")
                    self.status_buffer = bytearray(rest)
                    message = json.loads(line)
                    name = message.pop("event")
                    self.event(name, **message)
                    if name == "client_started":
                        self.client_pid = int(message["pid"])
                    elif name == "anchor_ready":
                        self.anchor_ready = True
                    elif name == "client_exited":
                        self.returncode = int(message["returncode"])
                    elif name == "launch_failed":
                        self.launch_failed = True
        return bytes(output)

    def send(self, data: bytes, *, submission: bool = False) -> None:
        """Write input without persisting content. Keep individual writes bounded."""
        if self.closed:
            raise ValueError("transport is closed")
        if not isinstance(data, bytes) or len(data) > 4096:
            raise ValueError("input must be at most 4096 bytes per write")
        view = memoryview(data)
        while view:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise PtyTimeout("input write deadline exceeded")
            _, writable, _ = select.select([], [self.master], [], min(remaining, 0.1))
            if writable:
                try:
                    count = os.write(self.master, view)
                except BlockingIOError:
                    continue
                view = view[count:]
        self.event("submission_sent" if submission else "input_sent", bytes=len(data))

    def _signal_owned_group(self, signum: int, *, record: bool = True) -> bool:
        if self.owned_group is None or not self.owned_group.signal(signum):
            return False
        if record:
            self.event("signal_sent", signal=signum)
        return True

    def client_identity(self) -> ProcessIdentity:
        if self.owned_group is None or self.client_pid is None:
            raise ValueError("no client identity has been observed")
        return self.owned_group.identity(self.client_pid)

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            if self.process is not None:
                # Before the anchor installs its handlers, SIGINT could kill the
                # owner before it can report/reap a newly launched direct child.
                # Wait for the owned startup handshake; timeout remains uncertain.
                until = time.monotonic() + self.config.grace + 1
                while (
                    not self.anchor_ready
                    and not self.launch_failed
                    and self.process.poll() is None
                    and time.monotonic() < until
                ):
                    self.pump(min(0.05, until - time.monotonic()), cleanup=True)
                # The anchor stays alive even after client exit, keeping the group
                # identity reserved until the final atomic group kill.
                for signum in (signal.SIGINT, signal.SIGTERM):
                    if not self.anchor_ready:
                        break
                    if not self._signal_owned_group(signum):
                        break
                    until = time.monotonic() + self.config.grace
                    while time.monotonic() < until and self.returncode is None:
                        self.pump(min(0.05, until - time.monotonic()), cleanup=True)
                if self.returncode is None and self.control_fd >= 0:
                    try:
                        os.write(self.control_fd, b"K")
                    except BrokenPipeError:
                        pass
                    until = time.monotonic() + self.config.grace
                    while time.monotonic() < until and self.returncode is None:
                        self.pump(min(0.05, until - time.monotonic()), cleanup=True)
                self._signal_owned_group(signal.SIGKILL)
                self.process.wait(timeout=self.config.grace + 1)
                # Drain bytes still queued after all owned descriptors close.
                until = time.monotonic() + self.config.grace
                while self.selector.get_map() and time.monotonic() < until:
                    self.pump(0.01, cleanup=True)
                self.event(
                    "pty_closed", client_returncode=self.returncode, output_bytes=self.total_output
                )
        finally:
            # A log/capture error during graceful cleanup must still stop the
            # owned group and close every descriptor. Do not log this fallback.
            with ExitStack() as resources:
                for stream in (self.raw, self.display, self.history):
                    if stream is not None:
                        resources.callback(stream.close)
                resources.callback(self.selector.close)
                for attribute in ("master", "status_fd", "control_fd"):
                    fd = getattr(self, attribute)
                    if fd >= 0:
                        resources.callback(os.close, fd)
                        setattr(self, attribute, -1)
                try:
                    if self.process is not None and self.process.poll() is None:
                        self._signal_owned_group(signal.SIGKILL, record=False)
                        self.process.wait(timeout=self.config.grace + 1)
                finally:
                    if self.retention is not None:
                        tail = safe_display(self.decoder.decode(b"", final=True))
                        if tail:
                            self.retention.append(b"", tail)
                        self.retention.close()
                        self.capture_failed = self.retention.failure

    def __exit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        try:
            if kind is not None and not self.closed:
                self.event("harness_exception", type=kind.__name__)
        finally:
            self.close()
