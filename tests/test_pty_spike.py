"""Exercise actual PTYs without running an AI client."""

import json
import os
import signal
import stat
import subprocess
import sys
import tempfile
import unittest
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

from fixtures.fake_terminal_client import BURST, SPLIT_CHUNKS

from ai_orchestrator.transport.transcripts import manifest
from scripts.codex_pty_spike import PtySpike, SpikeConfig, SpikeTimeout, operator_line, safe_display

FIXTURE = Path(__file__).parent.resolve() / "fixtures" / "fake_terminal_client.py"
HARNESS = Path(__file__).parent.parent.resolve() / "scripts" / "codex_pty_spike.py"


class Reader:
    def __init__(self, spike: PtySpike) -> None:
        self.spike = spike
        self.buffer = bytearray()

    def line(self, expected: str) -> dict[str, object]:
        while b"\n" not in self.buffer:
            self.buffer.extend(self.spike.pump())
        line, _, rest = self.buffer.partition(b"\n")
        self.buffer = bytearray(rest)
        value: object = json.loads(line)
        if not isinstance(value, dict) or value.get("event") != expected:
            raise AssertionError(f"expected {expected}, received {line!r}")
        return value

    def exact(self, size: int) -> bytes:
        while len(self.buffer) < size:
            self.buffer.extend(self.spike.pump())
        value = bytes(self.buffer[:size])
        del self.buffer[:size]
        return value

    def send(self, line: str) -> None:
        self.spike.send((line + "\n").encode())

    def submit(self) -> None:
        self.line("ready")
        self.spike.send(b"TASK caf\xc3\xa9\n", submission=True)
        self.line("submitted")

    def finish(self) -> int:
        while self.spike.returncode is None and not self.spike.launch_failed:
            self.spike.pump()
        assert self.spike.returncode is not None
        return self.spike.returncode


class PtySpikeTests(unittest.TestCase):
    @contextmanager
    def session(
        self,
        scenario: str = "complete",
        *,
        cap: int = 1024 * 1024,
        timeout: float = 5,
        code: str | None = None,
    ) -> Iterator[tuple[PtySpike, Reader]]:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            arguments = (
                ("-u", "-c", code)
                if code is not None
                else (
                    str(FIXTURE),
                    "--scenario",
                    scenario,
                    "--artifact-dir",
                    str(root / "artifacts"),
                )
            )
            config = SpikeConfig(
                Path(sys.executable),
                arguments,
                root,
                root / "logs",
                rows=31,
                columns=99,
                timeout=timeout,
                grace=0.2,
                transcript_cap=cap,
            )
            with PtySpike(config) as spike:
                yield spike, Reader(spike)

    def test_real_controlling_terminal_dimensions_and_cwd(self) -> None:
        code = (
            "import json, os, sys; "
            "t = open('/dev/tty'); "
            "print(json.dumps(dict(event='probe', tty=[os.isatty(i) for i in range(3)], "
            "foreground=os.tcgetpgrp(0)==os.getpgrp(), size=list(os.get_terminal_size()), "
            "cwd=os.getcwd())), flush=True); "
            "input(); print(json.dumps(dict(event='size', size=list(os.get_terminal_size()))), "
            "flush=True); print('stderr marker', file=sys.stderr)"
        )
        with self.session(code=code) as (spike, reader):
            probe = reader.line("probe")
            self.assertEqual(probe["tty"], [True, True, True])
            self.assertIs(probe["foreground"], True)
            self.assertEqual(probe["size"], [99, 31])
            self.assertEqual(probe["cwd"], str(spike.config.cwd))
            spike.resize(40, 120)
            reader.send("continue")
            self.assertEqual(reader.line("size")["size"], [120, 40])
            self.assertEqual(reader.finish(), 0)
            descriptors = (spike.master, spike.status_fd, spike.control_fd)
            spike.close()
            for fd in descriptors:
                with self.assertRaises(OSError):
                    os.fstat(fd)
            raw = (spike.config.output_dir / "raw.bin").read_bytes()
            self.assertIn(b"stderr marker", raw)
            self.assertNotIn(b"continue", raw)

    def test_lifecycle_and_private_logs_without_input_content(self) -> None:
        with self.session("input-wait") as (spike, reader):
            reader.submit()
            reader.line("input_request")
            spike.observe("input-wait")
            reader.send("RESPOND secret-not-for-logs")
            reader.line("resumed")
            artifact = reader.line("artifact")
            self.assertTrue(Path(str(artifact["path"])).is_file())
            reader.line("completed")
            spike.observe("turn-complete")
            self.assertEqual(reader.finish(), 0)
            spike.close()
            self.assertEqual(spike.master, -1)
            self.assertIsNotNone(spike.process)
            assert spike.process is not None
            self.assertIsNotNone(spike.process.returncode)
            for path in spike.config.output_dir.iterdir():
                self.assertEqual(stat.S_IMODE(path.stat().st_mode) & 0o077, 0)
                self.assertNotIn(b"secret-not-for-logs", path.read_bytes())
            self.assertEqual(stat.S_IMODE(spike.config.output_dir.stat().st_mode) & 0o077, 0)
            events = [
                json.loads(line)
                for line in (spike.config.output_dir / "events.jsonl").read_text().splitlines()
            ]
            self.assertEqual([event["seq"] for event in events], list(range(1, len(events) + 1)))
            names = [event["event"] for event in events]
            self.assertLess(names.index("client_started"), names.index("client_exited"))
            self.assertEqual(names[-1], "pty_closed")

    def test_split_bytes_preserved_and_controls_escaped(self) -> None:
        with self.session("split-output") as (spike, reader):
            reader.submit()
            for chunk in SPLIT_CHUNKS:
                self.assertEqual(reader.line("output_chunk")["size"], len(chunk))
                self.assertEqual(reader.exact(len(chunk)), chunk)
                reader.send("ACK")
            reader.line("artifact")
            reader.line("completed")
            self.assertEqual(reader.finish(), 0)
            spike.close()
            raw = (spike.config.output_dir / "raw.bin").read_bytes()
            display = (spike.config.output_dir / "display.txt").read_text()
            self.assertIn(b"caf\xc3", raw)
            # Fixture JSON headers sit between its raw chunks, so this combined
            # stream has invalid UTF-8. The harness preserves raw evidence.
            self.assertIn("caf", display)
            self.assertIn("\\x1b[", display)
            self.assertIn("\\rprogress", display)
            self.assertNotIn("\x1b", display)
            self.assertNotIn("\r", display)

    def test_incremental_unicode_across_actual_reads(self) -> None:
        code = (
            'import sys; print(\'{"event":"ready"}\', flush=True); input(); '
            "sys.stdout.buffer.write(b'caf\\xc3'); sys.stdout.buffer.flush(); input(); "
            "sys.stdout.buffer.write(b'\\xa9\\x1b[31m\\r'); sys.stdout.buffer.flush()"
        )
        with self.session(code=code) as (spike, reader):
            reader.line("ready")
            reader.send("GO")
            self.assertEqual(reader.exact(4), b"caf\xc3")
            reader.send("ACK")
            self.assertEqual(reader.exact(7), b"\xa9\x1b[31m\r")
            self.assertEqual(reader.finish(), 0)
            spike.close()
            display = (spike.config.output_dir / "display.txt").read_text()
            self.assertIn("café\\x1b[31m\\r", display)

    def test_burst_drains_after_cap_and_preserves_lifecycle_events(self) -> None:
        with self.session("output-burst", cap=200) as (spike, reader):
            reader.submit()
            self.assertEqual(reader.line("output_chunk")["size"], len(BURST))
            self.assertEqual(reader.exact(len(BURST)), BURST)
            reader.send("ACK")
            reader.line("artifact")
            reader.line("completed")
            self.assertEqual(reader.finish(), 0)
            spike.close()
            self.assertLessEqual(manifest(spike.config.output_dir)["retained_bytes"], 200)
            self.assertGreater(spike.total_output, len(BURST))
            names = [event["event"] for event in spike.events]
            self.assertEqual(names.count("output_truncated"), 1)
            self.assertIn("client_exited", names)
            self.assertIn("pty_closed", names)

    def test_no_completion_inference_from_artifact_exit_or_silence(self) -> None:
        with self.session("early-artifact") as (spike, reader):
            reader.submit()
            reader.line("artifact")
            reader.line("answer")
            reader.line("awaiting_continue")
            self.assertIsNone(spike.returncode)
            self.assertNotIn("operator_observation", [e["event"] for e in spike.events])
            reader.send("CONTINUE")
            reader.line("completed")
            self.assertEqual(reader.finish(), 0)
        with self.session("exit-without-artifact") as (spike, reader):
            reader.submit()
            self.assertEqual(reader.finish(), 0)
            self.assertFalse((spike.config.cwd / "artifacts").exists())
            self.assertNotIn("task_succeeded", [e["event"] for e in spike.events])

    def test_cancel_running_waiting_and_persistent_sessions(self) -> None:
        for scenario, expected in (
            ("hang", "hanging"),
            ("input-wait", "input_request"),
            ("persistent", "idle"),
        ):
            with self.subTest(scenario=scenario), self.session(scenario) as (spike, reader):
                reader.submit()
                if scenario == "persistent":
                    reader.line("artifact")
                    reader.line("completed")
                reader.line(expected)
                self.assertTrue(operator_line(spike, "/observe input-wait\n"))
                self.assertFalse(operator_line(spike, "/cancel\n"))
                spike.close()
                self.assertEqual(spike.returncode, 130)

    def test_child_cleanup_and_cancellation_escalation(self) -> None:
        for scenario in ("spawned-child", "ignore-first-cancel"):
            with self.subTest(scenario=scenario), self.session(scenario) as (spike, reader):
                reader.submit()
                pid = int(str(reader.line("child_started")["pid"]))
                spike.close()
                self.assertEqual(spike.returncode, 130)
                self.assertIn("child_stopped", (spike.config.output_dir / "raw.bin").read_text())
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)
                sent = [e["signal"] for e in spike.events if e["event"] == "signal_sent"]
                self.assertEqual(sent, [signal.SIGINT, signal.SIGTERM, signal.SIGKILL])

    def test_force_kill_client_that_ignores_cancellation(self) -> None:
        code = (
            "import signal; signal.signal(signal.SIGINT, signal.SIG_IGN); "
            "signal.signal(signal.SIGTERM, signal.SIG_IGN); "
            'print(\'{"event":"ready"}\', flush=True); signal.pause()'
        )
        with self.session(code=code) as (spike, reader):
            reader.line("ready")
            pid = spike.client_pid
            self.assertIsNotNone(pid)
            spike.close()
            self.assertEqual(spike.returncode, -signal.SIGKILL)
            assert pid is not None
            # The final group kill includes both the anchor and client.
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    def test_deadline_and_exception_clean_up(self) -> None:
        with self.session("hang", timeout=0.5) as (spike, reader):
            reader.submit()
            reader.line("hanging")
            with self.assertRaises(SpikeTimeout):
                while True:
                    spike.pump()
            spike.close()
            self.assertEqual(spike.returncode, 130)
        owned: PtySpike | None = None
        with self.assertRaisesRegex(RuntimeError, "injected"):
            with self.session("hang") as (spike, reader):
                owned = spike
                reader.submit()
                reader.line("hanging")
                raise RuntimeError("injected")
        assert owned is not None
        self.assertTrue(owned.closed)
        self.assertEqual(owned.master, -1)
        self.assertEqual(owned.returncode, 130)

    def test_output_observer_failure_closes_owned_resources(self) -> None:
        with self.session("hang") as (spike, reader):
            reader.submit()
            reader.line("hanging")
            with patch.object(spike, "on_output", side_effect=RuntimeError("observer failed")):
                with self.assertRaisesRegex(RuntimeError, "observer failed"):
                    spike.close()
            assert spike.process is not None
            self.assertIsNotNone(spike.process.returncode)
            self.assertEqual((spike.master, spike.status_fd, spike.control_fd), (-1, -1, -1))

    def test_validation_and_display_controls(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for kwargs in ({"rows": 0}, {"timeout": float("nan")}, {"transcript_cap": -1}):
                with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                    SpikeConfig(Path(sys.executable), (), root, root / "logs", **kwargs).validate()
            config = SpikeConfig(Path(sys.executable), (), root, root)
            with self.assertRaises(FileExistsError), PtySpike(config):
                pass
        self.assertEqual(safe_display("\x1b\r\x00\x9b\u202e\n"), "\\x1b\\r\\x00\\x9b\\u202e\n")

    def test_cli_round_trip_and_argument_boundaries(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            task = "literal ; $(not-a-command)"
            result = subprocess.run(
                [
                    sys.executable,
                    str(HARNESS),
                    "--executable",
                    sys.executable,
                    "--cwd",
                    str(root),
                    "--output-dir",
                    str(root / "logs"),
                    "--timeout",
                    "5",
                    "--",
                    str(FIXTURE),
                    "--scenario",
                    "input-wait",
                    "--artifact-dir",
                    str(root / "artifacts"),
                ],
                input=f"/submit TASK {task}\nRESPOND private-response\n".encode(),
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertIn(b'"event": "completed"', result.stdout)
            self.assertEqual((root / "artifacts" / "result.txt").read_text(), f"Result: {task}\n")
            self.assertNotIn(b"private-response", (root / "logs" / "raw.bin").read_bytes())

    def test_partial_operator_input_does_not_block_deadline(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with subprocess.Popen(
                [
                    sys.executable,
                    str(HARNESS),
                    "--executable",
                    sys.executable,
                    "--cwd",
                    str(root),
                    "--output-dir",
                    str(root / "logs"),
                    "--timeout",
                    "0.5",
                    "--",
                    str(FIXTURE),
                    "--scenario",
                    "complete",
                    "--artifact-dir",
                    str(root / "artifacts"),
                ],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
            ) as process:
                assert process.stdin is not None
                process.stdin.write(b"TASK incomplete")
                process.stdin.flush()
                try:
                    self.assertEqual(process.wait(timeout=5), 124)
                finally:
                    if process.poll() is None:
                        process.kill()
                        process.wait(timeout=2)
            self.assertFalse((root / "artifacts").exists())
            self.assertIn("deadline_exceeded", (root / "logs" / "events.jsonl").read_text())

    def test_exec_failure_is_recorded(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            executable = root / "invalid-executable"
            executable.write_bytes(b"invalid executable format")
            executable.chmod(0o700)
            with PtySpike(
                SpikeConfig(executable, (), root, root / "logs", timeout=3, grace=0.1)
            ) as spike:
                while not spike.launch_failed:
                    spike.pump()
                self.assertIsNone(spike.returncode)
                self.assertIn("launch_failed", [event["event"] for event in spike.events])

    def test_capture_failure_still_reaps_anchor_and_closes_descriptors(self) -> None:
        with self.session("hang") as (spike, reader):
            reader.submit()
            reader.line("hanging")
            # Cancellation produces output, whose failed capture must not abort
            # the final process-group kill or descriptor cleanup.
            with patch.object(spike, "_capture", side_effect=OSError("capture failed")):
                with self.assertRaisesRegex(OSError, "capture failed"):
                    spike.close()
            assert spike.process is not None
            self.assertIsNotNone(spike.process.returncode)
            self.assertEqual((spike.master, spike.status_fd, spike.control_fd), (-1, -1, -1))


if __name__ == "__main__":
    unittest.main()
