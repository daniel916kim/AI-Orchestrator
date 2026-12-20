"""Live process-group ownership; persisted PIDs never authorize signalling."""

import os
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
        return ProcessIdentity(client_pid, self.anchor.pid, self.anchor.pid, self.token)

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
