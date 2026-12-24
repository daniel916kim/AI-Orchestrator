"""Live process-group ownership; persisted PIDs never authorize signalling."""

import os
import socket
import subprocess
import sys
from dataclasses import dataclass, field
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.domain.models import ProcessIdentity


@dataclass(frozen=True, slots=True)
class OwnedProcessGroup:
    anchor: subprocess.Popen[bytes]
    token: str = field(default_factory=lambda: str(uuid4()))

    @classmethod
    def launch(
        cls,
        executable: Path,
        arguments: tuple[str, ...],
        cwd: Path,
        *,
        terminal_fd: int,
        status_fd: int,
        control_fd: int,
        environment: tuple[tuple[str, str], ...] = (),
    ) -> "OwnedProcessGroup":
        anchor = subprocess.Popen(
            [
                sys.executable,
                "-I",
                str(Path(__file__).with_name("_pty_child.py")),
                str(status_fd),
                str(control_fd),
                str(executable),
                *arguments,
            ],
            stdin=terminal_fd,
            stdout=terminal_fd,
            stderr=terminal_fd,
            cwd=cwd,
            start_new_session=True,
            pass_fds=(status_fd, control_fd),
            env={**os.environ, **dict(environment)},
        )
        return cls(anchor)

    def signal(self, signum: int) -> bool:
        if self.anchor.poll() is not None:
            return False
        try:
            if (
                os.getpgid(self.anchor.pid) != self.anchor.pid
                or os.getsid(self.anchor.pid) != self.anchor.pid
            ):
                raise RuntimeError("PTY process group ownership changed")
            os.killpg(self.anchor.pid, signum)
        except ProcessLookupError:
            return False
        return True

    def identity(self, client_pid: int) -> ProcessIdentity:
        """Record the launch identity; cancellation still requires this live handle."""
        return ProcessIdentity(
            client_pid,
            self.anchor.pid,
            self.anchor.pid,
            self.token,
            host_id=host_identity(),
            boot_id=diagnostic_value(Path("/proc/sys/kernel/random/boot_id")),
            process_start=process_start(client_pid),
            anchor_start=process_start(self.anchor.pid),
        )

    def absent(self) -> bool:
        """Observe group absence after reaping; never signal a saved PID/group.

        A reused group ID causes a conservative false result, never authority to
        kill it. This says nothing about descendants that changed their group.
        """
        if self.anchor.poll() is None:
            return False
        try:
            os.killpg(self.anchor.pid, 0)
        except ProcessLookupError:
            return True
        except PermissionError:
            pass
        return False


def diagnostic_value(path: Path) -> str | None:
    """Optional local evidence; never a signalling capability."""
    try:
        with path.open() as stream:
            value = stream.read(4096).strip()
        return value or None
    except OSError:
        return None


def process_start(pid: int) -> str | None:
    value = diagnostic_value(Path(f"/proc/{pid}/stat"))
    if value is None:
        return None
    # comm can contain spaces and parentheses; starttime is field 22.
    fields = value.rpartition(")")[2].split()
    return fields[19] if len(fields) > 19 and fields[19].isdigit() else None


def abandoned_process_evidence(identity: ProcessIdentity) -> dict[str, object]:
    """Diagnose reused/lost PIDs without signalling them or assuming descendants absent."""
    observed = process_start(identity.pid)
    return {
        "recorded_host_id": identity.host_id,
        "recorded_boot_id": identity.boot_id,
        "recorded_process_start": identity.process_start,
        "recorded_anchor_start": identity.anchor_start,
        "observed_host_id": host_identity(),
        "observed_boot_id": diagnostic_value(Path("/proc/sys/kernel/random/boot_id")),
        "observed_process_start": observed,
        "pid_reused": bool(
            identity.process_start and observed and identity.process_start != observed
        ),
        "descendants_absent": None,
        "reason": "lost_live_handle_cannot_rule_out_native_descendants",
    }


def host_identity() -> str:
    return diagnostic_value(Path("/etc/machine-id")) or "hostname:" + socket.gethostname()
