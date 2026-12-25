"""Predeclared project checks in a verified, read-only, single-process OS sandbox."""

import os
import platform
import shutil
import sys
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Protocol

from ai_orchestrator.domain.models import CheckResult, CheckStatus
from ai_orchestrator.transport.pty import PtyConfig, PtyTimeout, PtyTransport

from .submission import CheckSpec

PROFILE = "(version 1)(deny default)(allow file-read*)(allow process-exec)(allow sysctl-read)"
_LINUX_LAUNCHER = Path(__file__).parents[1] / "transport" / "_linux_check.py"
PROBE_MARKER = b"write-denied fork-denied spawn-denied network-denied\n"
PROBE_CODE = """import errno, os, socket, sys
outcomes = []
try:
    with open(sys.argv[1], "x"):
        pass
    outcomes.append("write-allowed")
except OSError as error:
    denied = error.errno in (errno.EPERM, errno.EACCES)
    outcomes.append("write-denied" if denied else "write-unverified")
try:
    pid = os.fork()
    if pid == 0:
        os._exit(0)
    os.waitpid(pid, 0)
    outcomes.append("fork-allowed")
except OSError as error:
    denied = error.errno in (errno.EPERM, errno.EACCES)
    outcomes.append("fork-denied" if denied else "fork-unverified")
try:
    pid = os.posix_spawn(sys.executable, [sys.executable, "-I", "-B", "-c", "pass"], os.environ)
    os.waitpid(pid, 0)
    outcomes.append("spawn-allowed")
except OSError as error:
    denied = error.errno in (errno.EPERM, errno.EACCES)
    outcomes.append("spawn-denied" if denied else "spawn-unverified")
connection = None
try:
    connection = socket.socket()
    connection.settimeout(0.2)
    connection.connect(("127.0.0.1", 9))
    outcomes.append("network-allowed")
except OSError as error:
    denied = error.errno in (errno.EPERM, errno.EACCES)
    outcomes.append("network-denied" if denied else "network-unverified")
finally:
    if connection is not None:
        connection.close()
print(" ".join(outcomes), flush=True)
"""


@dataclass(frozen=True, slots=True)
class CheckExecution:
    result: CheckResult
    cleanup_confirmed: bool
    output: Path | None = None
    truncated: bool = False
    reason: str | None = None
    resolved_executable: Path | None = None


class CheckRunner(Protocol):
    def run(
        self,
        check: CheckSpec,
        workspace: Path,
        directory: Path,
        cancel: threading.Event,
        remaining_seconds: float,
    ) -> CheckExecution: ...


@dataclass(frozen=True, slots=True)
class _ProcessEvidence:
    exit_code: int | None
    timed_out: bool
    cleanup: bool
    eof: bool
    truncated: bool
    capture_failed: bool = False


def _run(config: PtyConfig, cancel: threading.Event) -> _ProcessEvidence:
    if cancel.is_set():
        return _ProcessEvidence(None, False, True, False, False)
    transport = PtyTransport(config)
    timed_out = False
    try:
        transport.__enter__()
        while transport.returncode is None and not transport.launch_failed and not cancel.is_set():
            transport.pump(0.02)
    except PtyTimeout:
        timed_out = True
    finally:
        transport.close()
    cleanup = (
        transport.closed
        and transport.returncode is not None
        and transport.owned_group is not None
        and transport.owned_group.absent()
        and transport.selector.get_map() is None
        and all(getattr(transport, name) == -1 for name in ("master", "status_fd", "control_fd"))
        and all(
            stream is not None and stream.closed
            for stream in (transport.raw, transport.display, transport.history)
        )
    )
    return _ProcessEvidence(
        transport.returncode,
        timed_out,
        cleanup,
        transport.output_eof,
        transport.truncated,
        transport.capture_failed,
    )


class ReadOnlyChecks:
    """No unrestricted fallback. Writes, networking, IPC and fork are denied.

    Exec retains the sandbox and the direct child's protected Popen identity.
    Since forks are denied, direct-child reaping covers all check processes even
    when the single child changes its group. This does not upgrade Codex cleanup.
    """

    def __init__(self, *, output_cap: int = 1024 * 1024) -> None:
        if type(output_cap) is not int or output_cap < 0:
            raise ValueError("check output cap must be a nonnegative integer")
        self.output_cap = output_cap
        self._verified: bool | None = None
        self._probe_cleanup = True

    def _wrap(self, command: tuple[str, ...]) -> tuple[Path, tuple[str, ...]] | None:
        """Launcher and arguments enforcing the policy; None on an unsupported host."""
        raise NotImplementedError

    def _verify(
        self, workspace: Path, directory: Path, cancel: threading.Event, seconds: float
    ) -> bool:
        if cancel.is_set() or seconds <= 0:
            return False
        if self._verified is not None:
            return self._verified
        self._verified = False
        target = directory.parent / "denied-write-probe"
        wrapped = self._wrap((sys.executable, "-I", "-B", "-c", PROBE_CODE, str(target)))
        if wrapped is None or cancel.is_set():
            return False
        config = PtyConfig(
            *wrapped,
            workspace,
            directory,
            timeout=min(5, seconds),
            grace=0.3,
            transcript_cap=4096,
            rotating=False,
        )
        try:
            evidence = _run(config, cancel)
            self._probe_cleanup = evidence.cleanup
            self._verified = (
                evidence.exit_code == 0
                and evidence.cleanup
                and evidence.eof
                and not evidence.timed_out
                and not evidence.truncated
                and (directory / "raw.bin").read_bytes() == PROBE_MARKER
                and not target.exists()
            )
        except (OSError, ValueError):
            self._probe_cleanup = False
        return self._verified

    def run(
        self,
        check: CheckSpec,
        workspace: Path,
        directory: Path,
        cancel: threading.Event,
        remaining_seconds: float,
    ) -> CheckExecution:
        start = time.monotonic()
        if cancel.is_set() or remaining_seconds <= 0:
            return CheckExecution(
                CheckResult(
                    check.name, CheckStatus.SKIPPED, expected_exit_code=check.expected_exit_code
                ),
                True,
                reason="validation_cancelled_or_expired",
            )
        cwd = workspace if check.cwd == "." else workspace / check.cwd
        if not cwd.is_dir() or not cwd.resolve().is_relative_to(workspace.resolve()):
            return CheckExecution(
                CheckResult(
                    check.name, CheckStatus.UNKNOWN, expected_exit_code=check.expected_exit_code
                ),
                True,
                reason="unsafe_check_directory",
            )
        if not self._verify(
            workspace, directory.parent / "isolation-probe", cancel, remaining_seconds
        ):
            return CheckExecution(
                CheckResult(
                    check.name, CheckStatus.UNKNOWN, expected_exit_code=check.expected_exit_code
                ),
                self._probe_cleanup,
                reason="check_isolation_unavailable",
            )
        remaining = remaining_seconds - (time.monotonic() - start)
        if remaining <= 0 or cancel.is_set():
            return CheckExecution(
                CheckResult(
                    check.name, CheckStatus.SKIPPED, expected_exit_code=check.expected_exit_code
                ),
                True,
                reason="validation_cancelled_or_expired",
            )
        executable = Path(check.argv[0])
        if "/" in check.argv[0]:
            executable = (cwd / executable).resolve()
        else:
            found = shutil.which(check.argv[0])
            if found is None:
                return CheckExecution(
                    CheckResult(
                        check.name, CheckStatus.UNKNOWN, expected_exit_code=check.expected_exit_code
                    ),
                    True,
                    reason="check_executable_missing",
                )
            executable = Path(found).resolve()
        if not executable.is_file() or not os.access(executable, os.X_OK):
            return CheckExecution(
                CheckResult(
                    check.name, CheckStatus.UNKNOWN, expected_exit_code=check.expected_exit_code
                ),
                True,
                reason="check_executable_missing",
            )
        wrapped = self._wrap((str(executable), *check.argv[1:]))
        assert wrapped is not None  # the same host passed the probe
        config = PtyConfig(
            *wrapped,
            cwd,
            directory,
            timeout=min(check.timeout_seconds, remaining),
            grace=0.3,
            transcript_cap=self.output_cap,
            rotating=False,
            environment=(("PYTHONDONTWRITEBYTECODE", "1"), ("TERM", "dumb")),
        )
        evidence = _run(config, cancel)
        status, reason = CheckStatus.FAILED, None
        if evidence.timed_out:
            status, reason = CheckStatus.TIMED_OUT, "check_deadline"
        elif cancel.is_set():
            status, reason = CheckStatus.UNKNOWN, "validation_cancelled"
        elif evidence.capture_failed:
            status, reason = CheckStatus.UNKNOWN, "check_capture_failed"
        elif not evidence.cleanup or not evidence.eof:
            status, reason = CheckStatus.UNKNOWN, "check_cleanup_or_output_uncertain"
        elif evidence.exit_code == check.expected_exit_code:
            status = CheckStatus.PASSED
        return CheckExecution(
            CheckResult(check.name, status, evidence.exit_code, check.expected_exit_code),
            evidence.cleanup,
            directory / "display.txt",
            evidence.truncated,
            reason,
            executable,
        )


class MacReadOnlyChecks(ReadOnlyChecks):
    """Seatbelt profile on the verified macOS 26.3 arm64 host."""

    def _wrap(self, command: tuple[str, ...]) -> tuple[Path, tuple[str, ...]] | None:
        sandbox = Path("/usr/bin/sandbox-exec")
        if (
            platform.system() != "Darwin"
            or platform.machine() != "arm64"
            or platform.mac_ver()[0] != "26.3"
            or not sandbox.is_file()
        ):
            return None
        return sandbox, ("-p", PROFILE, *command)


class LinuxReadOnlyChecks(ReadOnlyChecks):
    """Landlock and seccomp on the verified Linux 6.8 aarch64 kernel series."""

    def _wrap(self, command: tuple[str, ...]) -> tuple[Path, tuple[str, ...]] | None:
        if (
            platform.system() != "Linux"
            or platform.machine() != "aarch64"
            or not platform.release().startswith("6.8.")
        ):
            return None
        return Path(sys.executable), ("-I", "-B", str(_LINUX_LAUNCHER), *command)


def native_checks(*, output_cap: int = 1024 * 1024) -> ReadOnlyChecks:
    """The host's enforced runner. Unsupported hosts fail its preflight."""
    runner = LinuxReadOnlyChecks if platform.system() == "Linux" else MacReadOnlyChecks
    return runner(output_cap=output_cap)
