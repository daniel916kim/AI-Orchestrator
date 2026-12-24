"""Cancellation before anchor initialization must retain child-reaping evidence."""

import os
import subprocess
import sys
import tempfile
import time
import unittest
from pathlib import Path
from unittest.mock import patch

from ai_orchestrator.transport.process import OwnedProcessGroup
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport


class PtyStartupTests(unittest.TestCase):
    def test_cancel_waits_for_anchor_handlers_before_signalling(self) -> None:
        gate_read, gate_write = os.pipe()
        helper = Path(__file__).parents[1] / "src/ai_orchestrator/transport/_pty_child.py"

        def launch(
            executable: Path,
            arguments: tuple[str, ...],
            cwd: Path,
            *,
            terminal_fd: int,
            status_fd: int,
            control_fd: int,
            environment: tuple[tuple[str, str], ...] = (),
        ) -> OwnedProcessGroup:
            program = (
                "import os,sys,runpy,json; "
                f"os.write({status_fd},"
                "(json.dumps({'event':'bootstrap_waiting'})+'\\n').encode()); "
                f"os.read({gate_read},1); "
                "helper=sys.argv.pop(1); runpy.run_path(helper,run_name='__main__')"
            )
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-I",
                    "-c",
                    program,
                    str(helper),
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
                pass_fds=(status_fd, control_fd, gate_read),
                env={**os.environ, **dict(environment)},
            )
            return OwnedProcessGroup(process)

        try:
            with tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary).resolve()
                transport = PtyTransport(
                    PtyConfig(
                        Path(sys.executable).resolve(),
                        ("-c", "import time; time.sleep(30)"),
                        root,
                        root / "capture",
                        timeout=3,
                        grace=0.05,
                    )
                )
                try:
                    with patch.object(OwnedProcessGroup, "launch", side_effect=launch):
                        transport.__enter__()
                    until = time.monotonic() + 2
                    while not any(e["event"] == "bootstrap_waiting" for e in transport.events):
                        self.assertLess(time.monotonic(), until)
                        transport.pump(0.05)
                    self.assertFalse(transport.anchor_ready)
                    original = transport.pump
                    released = False

                    def pump(timeout: float = 0.1, *, cleanup: bool = False) -> bytes:
                        nonlocal released
                        if cleanup and not released:
                            os.write(gate_write, b"g")
                            released = True
                        return original(timeout, cleanup=cleanup)

                    with patch.object(transport, "pump", side_effect=pump):
                        transport.close()
                    self.assertTrue(transport.anchor_ready)
                    self.assertIsNotNone(transport.returncode)
                    assert transport.owned_group is not None
                    self.assertTrue(transport.owned_group.absent())
                finally:
                    transport.close()
        finally:
            os.close(gate_read)
            os.close(gate_write)
