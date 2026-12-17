"""Bounded, protocol-neutral development harness for one owned PTY client.

Running this file is the only entry point; importing it never launches a client.
Use --help and DEVELOPMENT.md for the explicit invocation and operator commands.
"""

import argparse
import codecs
import errno
import fcntl
import json
import math
import os
import select
import selectors
import signal
import struct
import subprocess
import sys
import termios
import time
from collections.abc import Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from types import TracebackType
from typing import BinaryIO, TextIO


class SpikeTimeout(TimeoutError):
    """The wall-clock deadline expired; no completion is inferred."""


def safe_display(text: str) -> str:
    """Escape terminal controls, including ESC, CR, C1 and Unicode format controls."""
    return "".join(
        char if char == "\n" or char.isprintable() else ascii(char)[1:-1] for char in text
    )


@dataclass(frozen=True)
class SpikeConfig:
    executable: Path
    arguments: tuple[str, ...]
    cwd: Path
    output_dir: Path
    rows: int = 24
    columns: int = 80
    timeout: float = 60
    grace: float = 1.5
    transcript_cap: int = 100 * 1024 * 1024

    def validate(self) -> None:
        if not self.executable.is_absolute() or not os.access(self.executable, os.X_OK):
            raise ValueError("executable must be an absolute executable path")
        if not self.executable.is_file() or not self.cwd.is_dir():
            raise ValueError("executable must be a file and cwd an existing directory")
        if not 1 <= self.rows <= 65535 or not 1 <= self.columns <= 65535:
            raise ValueError("terminal dimensions must be between 1 and 65535")
        if any(not math.isfinite(value) or value <= 0 for value in (self.timeout, self.grace)):
            raise ValueError("timeout and grace must be finite and positive")
        if self.transcript_cap < 0:
            raise ValueError("transcript cap cannot be negative")


class PtySpike:
    """Single-threaded spike mechanics; callers must pump output continuously.

    No client protocol is interpreted here. An unreaped Popen anchor and verified
    session/group identity establish live ownership, rather than a saved PID.
    """

    def __init__(self, config: SpikeConfig) -> None:
        config.validate()
        self.config = config
        self.master = -1
        self.status_fd = -1
        self.control_fd = -1
        self.process: subprocess.Popen[bytes] | None = None
        self.selector = selectors.DefaultSelector()
        self.raw: BinaryIO | None = None
        self.display: TextIO | None = None
        self.history: TextIO | None = None
        self.events: list[dict[str, object]] = []
        self.returncode: int | None = None
        self.client_pid: int | None = None
        self.launch_failed = False
        self.closed = False
        self.last_display = ""
        self.captured = 0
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
        self.events.append(record)
        if self.history is not None:
            self.history.write(json.dumps(record) + "\n")
            self.history.flush()

    def observe(self, observation: str) -> None:
        if observation not in {"submission", "input-wait", "turn-complete", "artifact-validated"}:
            raise ValueError("unknown observation")
        self.event("operator_observation", observation=observation, source="operator")

    def __enter__(self) -> "PtySpike":
        try:
            # A fresh private directory avoids following or overwriting existing logs.
            self.config.output_dir.mkdir(mode=0o700)
            for name, attribute in (
                ("raw.bin", "raw"),
                ("display.txt", "display"),
                ("events.jsonl", "history"),
            ):
                fd = os.open(
                    self.config.output_dir / name, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600
                )
                stream = (
                    os.fdopen(fd, "wb")
                    if attribute == "raw"
                    else os.fdopen(fd, "w", encoding="utf-8")
                )
                setattr(self, attribute, stream)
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
            self.process = subprocess.Popen(
                [
                    sys.executable,
                    "-I",
                    str(Path(__file__).with_name("_pty_child.py")),
                    str(status_write),
                    str(control_read),
                    str(self.config.executable),
                    *self.config.arguments,
                ],
                stdin=slave,
                stdout=slave,
                stderr=slave,
                cwd=self.config.cwd,
                start_new_session=True,
                pass_fds=(status_write, control_read),
            )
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
        if not 1 <= rows <= 65535 or not 1 <= columns <= 65535:
            raise ValueError("invalid terminal dimensions")
        self._resize(self.master, rows, columns)
        self.event("terminal_resized", rows=rows, columns=columns)

    def _capture(self, data: bytes) -> None:
        self.total_output += len(data)
        kept = data[: max(0, self.config.transcript_cap - self.captured)]
        self.captured += len(kept)
        assert self.raw is not None and self.display is not None
        self.raw.write(kept)
        self.last_display = safe_display(self.decoder.decode(kept))
        self.display.write(self.last_display)
        self.raw.flush()
        self.display.flush()
        if len(kept) < len(data) and not self.truncated:
            self.truncated = True
            self.event("output_truncated", cap=self.config.transcript_cap)

    def pump(self, timeout: float = 0.1, *, cleanup: bool = False) -> bytes:
        """Drain a bounded read; return raw bytes for test consumers, never replay."""
        self.last_display = ""
        if not cleanup:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                self.event("deadline_exceeded")
                raise SpikeTimeout("PTY spike deadline exceeded")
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
                self.selector.unregister(key.fd)
                continue
            if key.data == "output":
                output.extend(data)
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
                    elif name == "client_exited":
                        self.returncode = int(message["returncode"])
                    elif name == "launch_failed":
                        self.launch_failed = True
        return bytes(output)

    def send(self, data: bytes, *, submission: bool = False) -> None:
        """Write input without persisting content. Keep individual writes bounded."""
        if len(data) > 4096:
            raise ValueError("input must be at most 4096 bytes per write")
        view = memoryview(data)
        while view:
            remaining = self.deadline - time.monotonic()
            if remaining <= 0:
                raise SpikeTimeout("input write deadline exceeded")
            _, writable, _ = select.select([], [self.master], [], min(remaining, 0.1))
            if writable:
                try:
                    count = os.write(self.master, view)
                except BlockingIOError:
                    continue
                view = view[count:]
        self.event("submission_sent" if submission else "input_sent", bytes=len(data))

    def _signal_owned_group(self, signum: int, *, record: bool = True) -> bool:
        anchor = self.process
        if anchor is None or anchor.poll() is not None:
            return False
        try:
            if os.getpgid(anchor.pid) != anchor.pid or os.getsid(anchor.pid) != anchor.pid:
                raise RuntimeError("PTY process group ownership changed")
            os.killpg(anchor.pid, signum)
        except ProcessLookupError:
            return False
        if record:
            self.event("signal_sent", signal=signum)
        return True

    def close(self) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            if self.process is not None:
                # The anchor stays alive even after client exit, keeping the group
                # identity reserved until the final atomic group kill.
                for signum in (signal.SIGINT, signal.SIGTERM):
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
                    if self.display is not None:
                        self.display.write(safe_display(self.decoder.decode(b"", final=True)))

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


def operator_line(spike: PtySpike, line: str) -> bool:
    """Handle explicit operator actions; never infer instructions from client output."""
    if line.strip() in {"/cancel", "/quit"}:
        spike.event("operator_cancelled")
        return False
    if line.startswith("/observe "):
        spike.observe(line.strip().split(" ", 1)[1])
    elif line.startswith("/resize "):
        _, rows, columns = line.split()
        spike.resize(int(rows), int(columns))
    elif line.startswith("/submit "):
        spike.send(line[len("/submit ") :].encode(), submission=True)
    else:
        spike.send(line.encode())
    return True


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--cwd", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--rows", type=int, default=24)
    parser.add_argument("--columns", type=int, default=80)
    parser.add_argument("--timeout", type=float, default=60)
    parser.add_argument("--grace", type=float, default=1.5)
    parser.add_argument("--transcript-cap", type=int, default=100 * 1024 * 1024)
    parser.add_argument("arguments", nargs=argparse.REMAINDER, help="client arguments after --")
    args = parser.parse_args(argv)
    arguments = args.arguments[1:] if args.arguments[:1] == ["--"] else args.arguments
    config = SpikeConfig(
        args.executable,
        tuple(arguments),
        args.cwd,
        args.output_dir,
        args.rows,
        args.columns,
        args.timeout,
        args.grace,
        args.transcript_cap,
    )
    try:
        with PtySpike(config) as spike:
            print(
                "Operator commands: /submit TEXT, /observe NAME, /resize ROWS COLS, /cancel.",
                file=sys.stderr,
            )
            stdin_open = True
            input_buffer = bytearray()
            while spike.returncode is None and not spike.launch_failed:
                spike.pump()
                print(spike.last_display, end="", flush=True)
                if stdin_open and select.select([sys.stdin], [], [], 0)[0]:
                    data = os.read(sys.stdin.fileno(), 4096)
                    if not data:
                        stdin_open = False
                        if input_buffer:
                            input_buffer.extend(b"\n")
                    else:
                        input_buffer.extend(data)
                    while b"\n" in input_buffer:
                        line, _, rest = input_buffer.partition(b"\n")
                        input_buffer = bytearray(rest)
                        if len(line) > 4095:
                            raise ValueError("operator input line exceeds 4095 bytes")
                        if not operator_line(spike, line.decode("utf-8") + "\n"):
                            return 130
                    if len(input_buffer) > 4095:
                        raise ValueError("operator input line exceeds 4095 bytes")
            return 127 if spike.launch_failed else (spike.returncode or 0)
    except SpikeTimeout as error:
        print(str(error), file=sys.stderr)
        return 124
    except KeyboardInterrupt:
        return 130
    except (OSError, ValueError) as error:
        print(safe_display(str(error)), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
