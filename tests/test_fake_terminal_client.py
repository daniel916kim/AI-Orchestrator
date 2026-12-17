"""Check fixture behavior through pipes; owned PTY transport follows in Step 2."""

import asyncio
import codecs
import json
import os
import signal
import sys
import tempfile
import unittest
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fixtures.fake_terminal_client import BURST, SPLIT_CHUNKS

FIXTURE = Path(__file__).parent / "fixtures" / "fake_terminal_client.py"


class Client:
    def __init__(self, process: asyncio.subprocess.Process, directory: Path) -> None:
        self.process = process
        self.directory = directory
        assert process.stdin is not None
        assert process.stdout is not None
        self.stdin = process.stdin
        self.stdout = process.stdout

    async def send(self, command: str) -> None:
        self.stdin.write((command + "\n").encode())
        await self.stdin.drain()

    async def event(self, expected: str) -> dict[str, object]:
        raw = await self.stdout.readline()
        value: object = json.loads(raw)
        if not isinstance(value, dict) or value.get("event") != expected:
            raise AssertionError(f"expected {expected}, received {raw!r}")
        return value


class FakeTerminalClientTests(unittest.IsolatedAsyncioTestCase):
    @asynccontextmanager
    async def client(self, scenario: str, timeout: int = 30) -> AsyncIterator[Client]:
        with tempfile.TemporaryDirectory() as directory:
            async with asyncio.timeout(10):
                process = await asyncio.create_subprocess_exec(
                    sys.executable,
                    str(FIXTURE),
                    "--scenario",
                    scenario,
                    "--artifact-dir",
                    directory,
                    "--timeout",
                    str(timeout),
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    start_new_session=True,
                    cwd=directory,
                )
                try:
                    yield Client(process, Path(directory).resolve())
                finally:
                    if process.returncode is None:
                        # Kill this test's owned group, including descendants on failures.
                        try:
                            os.killpg(process.pid, signal.SIGKILL)
                        except ProcessLookupError:
                            pass
                    await asyncio.wait_for(process.wait(), timeout=2)
                    assert process.stderr is not None
                    self.assertEqual(await process.stderr.read(), b"")

    async def submit(self, client: Client) -> None:
        await client.event("ready")
        await client.send("TASK café task")
        await client.event("submitted")

    async def completed(self, client: Client) -> None:
        event = await client.event("artifact")
        self.assertEqual(event["path"], str(client.directory / "result.txt"))
        self.assertEqual(
            (client.directory / "result.txt").read_text(encoding="utf-8"), "Result: café task\n"
        )
        await client.event("completed")

    async def test_normal_and_persistent_completion(self) -> None:
        for scenario in ("complete", "persistent"):
            with self.subTest(scenario=scenario):
                async with self.client(scenario) as client:
                    await self.submit(client)
                    await self.completed(client)
                    if scenario == "persistent":
                        await client.event("idle")
                        self.assertIsNone(client.process.returncode)
                        await client.send("QUIT")
                        await client.event("bye")
                    self.assertEqual(await client.process.wait(), 0)

    async def test_known_and_unknown_input_wait(self) -> None:
        for scenario, event in (
            ("input-wait", "input_request"),
            ("unknown-input", "unrecognized_prompt"),
        ):
            with self.subTest(scenario=scenario):
                async with self.client(scenario) as client:
                    await self.submit(client)
                    self.assertEqual((await client.event(event))["id"], "1")
                    self.assertFalse((client.directory / "result.txt").exists())
                    await client.send("RESPOND private answer")
                    await client.event("resumed")
                    await self.completed(client)
                    self.assertEqual(await client.process.wait(), 0)

    async def test_misleading_prompt_is_answer_text(self) -> None:
        async with self.client("misleading-prompt") as client:
            await self.submit(client)
            answer = await client.event("answer")
            self.assertIn("input_request", str(answer["text"]))
            await self.completed(client)
            self.assertEqual(await client.process.wait(), 0)

    async def test_artifact_and_completion_text_precede_real_completion(self) -> None:
        async with self.client("early-artifact") as client:
            await self.submit(client)
            await client.event("artifact")
            self.assertTrue((client.directory / "result.txt").is_file())
            self.assertIn("completed", str((await client.event("answer"))["text"]))
            await client.event("awaiting_continue")
            self.assertIsNone(client.process.returncode)
            await client.send("CONTINUE")
            await client.event("completed")
            self.assertEqual(await client.process.wait(), 0)

    async def test_split_unicode_controls_and_redraw(self) -> None:
        async with self.client("split-output") as client:
            await self.submit(client)
            decoder = codecs.getincrementaldecoder("utf-8")()
            decoded = ""
            for expected in SPLIT_CHUNKS:
                header = await client.event("output_chunk")
                self.assertEqual(header["size"], len(expected))
                data = await client.stdout.readexactly(len(expected))
                self.assertEqual(data, expected)
                decoded += decoder.decode(data)
                await client.send("ACK")
            decoded += decoder.decode(b"", final=True)
            self.assertEqual(decoded, "café \x1b[31mred\x1b[0m\rprogress 100%")
            await self.completed(client)
            self.assertEqual(await client.process.wait(), 0)

    async def test_output_burst_requires_multiple_reads(self) -> None:
        async with self.client("output-burst") as client:
            await self.submit(client)
            self.assertEqual((await client.event("output_chunk"))["size"], len(BURST))
            chunks = [await client.stdout.readexactly(4096) for _ in range(len(BURST) // 4096)]
            self.assertEqual(b"".join(chunks), BURST)
            await client.send("ACK")
            await self.completed(client)
            self.assertEqual(await client.process.wait(), 0)

    async def test_failure_before_and_after_submission(self) -> None:
        async with self.client("startup-failure") as client:
            self.assertIs((await client.event("startup_failed"))["submitted"], False)
            self.assertEqual(await client.process.wait(), 17)
            self.assertEqual(await client.stdout.read(), b"")
            self.assertEqual(list(client.directory.iterdir()), [])
        async with self.client("abrupt-exit") as client:
            await self.submit(client)
            self.assertIs((await client.event("exiting"))["submitted"], True)
            self.assertEqual(await client.process.wait(), 23)
            self.assertEqual(await client.stdout.read(), b"")
            self.assertEqual(list(client.directory.iterdir()), [])

    async def test_zero_exit_does_not_imply_artifact_or_completion(self) -> None:
        async with self.client("exit-without-artifact") as client:
            await self.submit(client)
            self.assertEqual(await client.process.wait(), 0)
            self.assertEqual(await client.stdout.read(), b"")
            self.assertEqual(list(client.directory.iterdir()), [])

    async def test_cancel_hang_and_input_wait(self) -> None:
        for scenario, event in (("hang", "hanging"), ("input-wait", "input_request")):
            with self.subTest(scenario=scenario):
                async with self.client(scenario) as client:
                    await self.submit(client)
                    await client.event(event)
                    client.process.send_signal(signal.SIGINT)
                    await client.event("cancelled")
                    self.assertEqual(await client.process.wait(), 130)
                    self.assertEqual(list(client.directory.iterdir()), [])

    async def test_child_cleanup_and_ignored_first_cancellation(self) -> None:
        for scenario in ("spawned-child", "ignore-first-cancel"):
            with self.subTest(scenario=scenario):
                async with self.client(scenario) as client:
                    await self.submit(client)
                    pid = (await client.event("child_started"))["pid"]
                    self.assertIsInstance(pid, int)
                    client.process.terminate()
                    if scenario == "ignore-first-cancel":
                        await client.event("cancel_ignored")
                        self.assertIsNone(client.process.returncode)
                        client.process.terminate()
                    await client.event("cancelled")
                    stopped = await client.event("child_stopped")
                    self.assertEqual(stopped["pid"], pid)
                    self.assertIsNotNone(stopped["returncode"])
                    self.assertEqual(await client.process.wait(), 130)
                    assert isinstance(pid, int)
                    with self.assertRaises(ProcessLookupError):
                        os.kill(pid, 0)

    async def test_fixture_has_its_own_deadline(self) -> None:
        async with self.client("hang", timeout=1) as client:
            await self.submit(client)
            await client.event("hanging")
            await client.event("deadline_exceeded")
            self.assertEqual(await client.process.wait(), 124)

    async def test_deadline_also_reaps_child(self) -> None:
        async with self.client("spawned-child", timeout=1) as client:
            await self.submit(client)
            pid = (await client.event("child_started"))["pid"]
            await client.event("deadline_exceeded")
            self.assertEqual((await client.event("child_stopped"))["pid"], pid)
            self.assertEqual(await client.process.wait(), 124)
            assert isinstance(pid, int)
            with self.assertRaises(ProcessLookupError):
                os.kill(pid, 0)

    async def test_invalid_command_and_eof_fail_explicitly(self) -> None:
        for eof in (False, True):
            with self.subTest(eof=eof):
                async with self.client("complete") as client:
                    await client.event("ready")
                    if eof:
                        client.stdin.close()
                    else:
                        await client.send("WRONG")
                    await client.event("protocol_error")
                    self.assertEqual(await client.process.wait(), 2)
                    self.assertEqual(list(client.directory.iterdir()), [])


if __name__ == "__main__":
    unittest.main()
