"""CLI subprocesses against the actual supervisor and deterministic PTY adapter."""

import asyncio
import json
import os
import pty
import shutil
import signal
import sys
import tempfile
import termios
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

import test_supervisor
from test_supervisor import SupervisorFixture

from ai_orchestrator.domain.events import Diagnostic, EventScope, EventSource, Observation
from ai_orchestrator.orchestration.ipc import Ownership, receive, send
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store


class CliTests(SupervisorFixture):
    async def test_acceptance_reconnect_handshakes_a_quiet_manual_wait(self) -> None:
        from unittest.mock import patch

        from scripts.run_manual_acceptance import ManualAcceptance

        await self.launch("manual")
        run_id = await self.submit()
        request = await self.inspection(run_id)
        acceptance = object.__new__(ManualAcceptance)
        acceptance.directory = self.root
        acceptance.command = [
            sys.executable,
            "-m",
            "ai_orchestrator",
            "--state-dir",
            str(self.state),
        ]
        acceptance.run_id = run_id
        acceptance.sequence = 0
        acceptance.attachments = []
        acceptance.report = {}
        control = {"cursor": request["evidence_cursor"], "actions": []}
        with patch.dict(os.environ, self.environment):
            await asyncio.wait_for(asyncio.to_thread(acceptance.wait_checks, request, control), 15)
        self.assertTrue(acceptance.report["wait_controls"]["same_request_reconnect"])
        self.assertEqual(acceptance.report["wait_controls"]["request_id"], request["id"])
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)

    async def inspection(self, run_id: str) -> dict[str, object]:
        async with asyncio.timeout(10):
            while True:
                code, output, errors = await self.cli("run", "inspect", run_id)
                self.assertEqual(code, 0, errors)
                requests = json.loads(output)["inspection_requests"]
                if requests:
                    return dict(requests[0])
                await asyncio.sleep(0.02)

    async def test_manual_claim_contention_uncertainty_reconnect_and_cancel(self) -> None:
        client = await self.launch("manual")
        run_id = await self.submit()
        request = await self.inspection(run_id)
        args = (
            "run",
            "attach",
            run_id,
            "--inspection-action",
            "input",
            "--request",
            str(request["id"]),
            "--evidence-cursor",
            str(request["evidence_cursor"]),
        )
        first = await self.process(*args)
        assert first.stderr is not None and first.stdin is not None
        async with asyncio.timeout(5):
            while b"enter one response" not in await first.stderr.readline():
                pass
        code, output, errors = await self.cli(*args, content=b"competing-secret\n")
        self.assertEqual(code, 4, errors)
        self.assertNotIn("competing-secret", output + errors)
        first.stdin.write(b"private-manual-secret\n")
        await first.stdin.drain()
        async with asyncio.timeout(5):
            while b"consumption is uncertain" not in await first.stderr.readline():
                pass
        first.send_signal(signal.SIGINT)
        output_bytes, error_bytes = await first.communicate()
        self.assertNotIn(b"private-manual-secret", output_bytes + error_bytes)
        async with asyncio.timeout(5):
            while (await self.inspection(run_id))["owner_id"] is not None:
                await asyncio.sleep(0.02)
        snapshot = await self.inspect(client, {"run_id": run_id})
        self.assertIn('"state": "uncertain"', json.dumps(snapshot["input_deliveries"]))
        self.assertNotIn("private-manual-secret", json.dumps(snapshot))
        self.assertEqual((await self.cli(*args, content=b"retry-secret\n"))[0], 4)
        status = (await client.request("status"))["result"]
        assert isinstance(status, dict)
        self.assertEqual(status["occupied_sessions"], 1)
        self.assertEqual(status["waiting_sessions"], {"waiting_for_inspection": 1})
        params = {"run_id": run_id, "request_id": request["id"]}
        self.assertNotIn("error", await client.request("inspection_claim", params, version=2))
        self.assertNotIn("error", await client.request("cancel", {"run_id": run_id}))
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)
        self.assertIn(
            "error",
            await client.request(
                "inspection_action",
                {**params, "cursor": request["evidence_cursor"], "action": "continue"},
                version=2,
            ),
        )
        self.assertEqual((await self.inspection(run_id))["status"], "closed")

    async def test_inspection_wait_decision_and_selectors_before_input(self) -> None:
        await self.launch("manual")
        run_id = await self.submit()
        request = await self.inspection(run_id)
        args = (
            "run",
            "attach",
            run_id,
            "--request",
            str(request["id"]),
            "--evidence-cursor",
            str(request["evidence_cursor"]),
        )
        for extra in (("--task", "missing"), ("--evidence-cursor", "0")):
            code, output, errors = await self.cli(
                *args, "--inspection-action", "input", *extra, content=b"selector-secret\n"
            )
            self.assertEqual(code, 4, errors)
            self.assertNotIn("selector-secret", output + errors)
            self.assertNotIn("enter one response", errors)
        process = await self.process(*args, "--inspection-action", "wait")
        assert process.stderr is not None
        async with asyncio.timeout(5):
            while b"decision recorded" not in await process.stderr.readline():
                pass
        process.send_signal(signal.SIGINT)
        await process.communicate()
        updated = await self.inspection(run_id)
        self.assertEqual(updated["decision"], "wait")
        self.assertEqual(updated["inspected_cursor"], request["evidence_cursor"])
        self.assertIsNotNone(updated["decision_owner_id"])
        self.assertEqual(updated["status"], "pending")
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)

    async def test_mixed_client_inspection_labels_and_occupied_waits(self) -> None:
        client = await self.launch("mixed-manual")
        spec = test_supervisor.GraphSupervisorTests.graph(self)  # type: ignore[arg-type]
        tasks = spec["tasks"]
        assert isinstance(tasks, list)
        tasks[1]["client_profile"] = "fixture-claude"
        path = self.root / "mixed.json"
        path.write_text(json.dumps(spec))
        code, output, errors = await self.cli("run", "start", "--spec", str(path))
        self.assertEqual(code, 0, errors)
        run_id = output.strip()
        inspection = await self.inspection(run_id)
        async with asyncio.timeout(10):
            while True:
                snapshot = await self.inspect(client, {"run_id": run_id})
                if snapshot["input_requests"]:
                    break
                await asyncio.sleep(0.02)
        code, output, errors = await self.cli("run", "list")
        self.assertEqual(code, 0, errors)
        listed = json.loads(output)[0]
        self.assertEqual({c["adapter"] for c in listed["clients"]}, {"codex", "claude"})
        self.assertEqual(listed["pending_interventions"]["inspection_requests"], 1)
        self.assertEqual(listed["pending_interventions"]["input_requests"], 1)
        code, output, errors = await self.cli("run", "attach", run_id, "--no-follow")
        self.assertEqual(code, 0, errors)
        self.assertIn('"adapter": "claude"', output)
        self.assertIn('"adapter": "codex"', output)
        self.assertIn('"version": "fake-terminal-client-v1"', output)
        params = {"run_id": run_id, "request_id": inspection["id"]}
        self.assertNotIn("error", await client.request("inspection_claim", params, version=2))
        status = (await client.request("status"))["result"]
        assert isinstance(status, dict)
        self.assertEqual(status["occupied_sessions"], 2)
        self.assertEqual(
            status["waiting_sessions"],
            {
                "waiting_for_input": 1,
                "waiting_for_inspection": 1,
            },
        )
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)
        await self.shutdown()
        before = (self.state / "state.sqlite3").read_bytes()
        code, output, errors = await self.cli("run", "inspect", run_id)
        self.assertEqual(code, 0, errors)
        snapshot = json.loads(output)
        self.assertEqual(snapshot["inspection_requests"][0]["status"], "closed")
        self.assertEqual(before, (self.state / "state.sqlite3").read_bytes())
        report = json.loads((self.state / snapshot["run_reports"][0]["path"]).read_text())
        self.assertEqual(report["schema_version"], 2)
        self.assertEqual({c["adapter"] for c in report["clients"]}, {"codex", "claude"})
        self.assertTrue(report["inspection_requests"])
        self.assertEqual(report["omitted"], {})
        self.assertTrue(report["cleanup"])

    async def test_cancel_cli_during_owned_integration_preserves_accepted_tasks(self) -> None:
        await self.launch("integration-wait")
        spec = test_supervisor.GraphSupervisorTests.graph(self)  # type: ignore[arg-type]
        spec["tasks"] = spec["tasks"][:2]  # type: ignore[index]
        path = self.root / "graph.json"
        path.write_text(json.dumps(spec))
        code, stdout, stderr = await self.cli("run", "start", "--spec", str(path))
        self.assertEqual(code, 0, stderr)
        run_id = stdout.strip()
        async with asyncio.timeout(10):
            while not (self.state / "integration-ready.json").exists():
                await asyncio.sleep(0.02)
        code, output, stderr = await self.cli("run", "cancel", run_id)
        self.assertEqual(code, 0, stderr)
        self.assertTrue(json.loads(output)["acknowledged"])
        self.assertFalse(json.loads(output)["cleanup_confirmed"])
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)
        code, output, _ = await self.cli("run", "inspect", run_id)
        self.assertEqual(code, 0)
        snapshot = json.loads(output)
        self.assertTrue(all(task["record"]["state"] == "succeeded" for task in snapshot["tasks"]))
        self.assertEqual(snapshot["integrations"][0]["state"], "cancelled")
        self.assertEqual(snapshot["scheduling"]["capacity"]["occupied_git"], 0)

    async def test_coordinator_request_before_launch_hidden_answer_and_task_selection(self) -> None:
        client = await self.launch("coordinator-wait")
        spec = test_supervisor.GraphSupervisorTests.graph(self)  # type: ignore[arg-type]
        path = self.root / "graph.json"
        path.write_text(json.dumps(spec))
        code, stdout, stderr = await self.cli("run", "start", "--spec", str(path))
        self.assertEqual(code, 0, stderr)
        run_id = stdout.strip()
        snapshot = await self.inspect(client, {"run_id": run_id})
        self.assertEqual(snapshot["attempts"], [])
        requests = snapshot["coordinator_requests"]
        graph = snapshot["graph"]
        assert isinstance(requests, list) and isinstance(graph, list)
        request = next(r for r in requests if r["task_id"] == graph[0]["task_id"])
        self.assertEqual(
            (
                await self.cli(
                    "run",
                    "attach",
                    run_id,
                    "--task",
                    "b",
                    "--input",
                    "--request",
                    request["id"],
                    content=b"wrong-task\n",
                )
            )[0],
            4,
        )
        process = await self.process(
            "run", "attach", run_id, "--task", "a", "--input", "--request", request["id"]
        )
        assert process.stderr is not None and process.stdin is not None
        async with asyncio.timeout(5):
            while b"enter one response" not in await process.stderr.readline():
                pass
        secret = b"private-task-context"
        process.stdin.write(secret + b"\n")
        await process.stdin.drain()
        async with asyncio.timeout(5):
            while True:
                updated = await self.inspect(client, {"run_id": run_id})
                rows = updated["coordinator_requests"]
                assert isinstance(rows, list)
                if next(r for r in rows if r["id"] == request["id"])["resolved"]:
                    break
                await asyncio.sleep(0.02)
        process.send_signal(signal.SIGINT)
        output, errors = await process.communicate()
        self.assertNotIn(secret, output + errors)
        self.assertNotIn(secret.decode(), json.dumps(updated))
        self.assertTrue(all(not r["resolved"] for r in rows if r["id"] != request["id"]))
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)

    async def submit_graph(self) -> tuple[str, dict[str, object]]:
        client = await self.launch()
        path = self.root / "graph.json"
        spec = test_supervisor.GraphSupervisorTests.graph(self)  # type: ignore[arg-type]
        spec["combined_checks"] = [{"name": "combined", "argv": ["tool", "--verify"]}]
        path.write_text(json.dumps(spec))
        code, stdout, stderr = await self.cli("run", "start", "--spec", str(path))
        self.assertEqual(code, 0, stderr)
        run_id = str(UUID(stdout.strip()))
        async with asyncio.timeout(10):
            while True:
                snapshot = await self.inspect(client, {"run_id": run_id})
                requests = snapshot["input_requests"]
                assert isinstance(requests, list)
                if len(requests) == 2:
                    return run_id, snapshot
                await asyncio.sleep(0.02)

    async def test_graph_start_inspect_filter_reconnect_and_cancel_offline(self) -> None:
        run_id, snapshot = await self.submit_graph()
        code, output, _ = await self.cli("run", "list")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(output)[0]["counts"]["tasks"]["waiting_for_input"], 2)
        code, output, _ = await self.cli("supervisor", "status")
        self.assertEqual(code, 0)
        status = json.loads(output)
        self.assertEqual(status["effective_capacity"], 2)
        self.assertEqual(status["live_sessions"], 2)
        code, output, _ = await self.cli("run", "inspect", run_id)
        self.assertEqual(code, 0)
        inspected = json.loads(output)
        self.assertEqual(len(inspected["graph"]), 3)
        self.assertEqual(inspected["combined_checks"][0]["name"], "combined")
        self.assertEqual(inspected["scheduling"]["waiting"][0]["reason"], "dependency_not_accepted")
        selected = inspected["graph"][0]["task_id"]
        code, output, stderr = await self.cli("run", "attach", run_id, "--task", "a", "--no-follow")
        self.assertEqual(code, 0, stderr)
        lines = output.splitlines()
        events = [json.loads(line) for line in lines if line.startswith("{") and '"scope":' in line]
        self.assertTrue(events)
        self.assertTrue(all(event["scope"]["task_id"] in (None, selected) for event in events))
        cursor = events[-1]["id"]
        code, output, stderr = await self.cli(
            "run", "attach", run_id, "--task", "a", "--after", str(cursor), "--no-follow"
        )
        self.assertEqual(code, 0, stderr)
        for line in output.splitlines():
            if line.startswith("{") and '"scope":' in line:
                self.assertGreater(json.loads(line)["id"], cursor)
        self.assertEqual(
            (await self.cli("run", "attach", run_id, "--task", "missing", "--no-follow"))[0], 4
        )
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)
        await self.shutdown()
        before = (self.state / "state.sqlite3").read_bytes()
        code, output, stderr = await self.cli("run", "inspect", run_id)
        self.assertEqual(code, 0, stderr)
        self.assertTrue(json.loads(output)["run_reports"])
        self.assertEqual(before, (self.state / "state.sqlite3").read_bytes())

    async def test_graph_input_requires_unambiguous_selection_and_disconnect_is_local(self) -> None:
        run_id, snapshot = await self.submit_graph()
        code, output, stderr = await self.cli(
            "run", "attach", run_id, "--input", content=b"never-send\n"
        )
        self.assertEqual(code, 4, stderr)
        self.assertNotIn("never-send", output + stderr)
        requests = snapshot["input_requests"]
        assert isinstance(requests, list)
        first_id = requests[0]["record"]["id"]
        second_id = requests[1]["record"]["id"]
        first = await self.process("run", "attach", run_id, "--input", "--request", first_id)
        assert first.stderr is not None
        async with asyncio.timeout(5):
            while b"enter one response" not in await first.stderr.readline():
                pass
        second = await self.process("run", "attach", run_id, "--input", "--request", second_id)
        assert second.stderr is not None
        async with asyncio.timeout(5):
            while b"enter one response" not in await second.stderr.readline():
                pass
        first.send_signal(signal.SIGINT)
        await first.communicate()
        async with asyncio.timeout(5):
            while True:
                code, output, _ = await self.cli("run", "inspect", run_id)
                self.assertEqual(code, 0)
                pending = {
                    r["record"]["id"]: r["record"] for r in json.loads(output)["input_requests"]
                }
                if pending[first_id]["input_owner_id"] is None:
                    break
                await asyncio.sleep(0.02)
        self.assertIsNotNone(pending[second_id]["input_owner_id"])
        self.assertEqual(
            (
                await self.cli(
                    "run",
                    "attach",
                    run_id,
                    "--input",
                    "--request",
                    second_id,
                    content=b"not-sent\n",
                )
            )[0],
            4,
        )
        second.send_signal(signal.SIGINT)
        await second.communicate()
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        self.assertEqual((await self.cli("run", "attach", run_id))[0], 5)

    async def process(
        self, *arguments: str, stdin_fd: int | None = None
    ) -> asyncio.subprocess.Process:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "ai_orchestrator",
            "--state-dir",
            str(self.state),
            *arguments,
            stdin=stdin_fd if stdin_fd is not None else asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.environment,
        )

        async def clean() -> None:
            if process.returncode is None:
                process.kill()  # Test-owned live subprocess only; never persisted worker metadata.
                await process.wait()

        self.addAsyncCleanup(clean)
        return process

    async def cli(self, *arguments: str, content: bytes | None = None) -> tuple[int, str, str]:
        process = await self.process(*arguments)
        try:
            stdout, stderr = await asyncio.wait_for(process.communicate(content), 12)
        except TimeoutError as error:
            destination = Path(tempfile.mkdtemp(prefix="ao-cli-timeout-", dir="/private/tmp"))
            shutil.copytree(
                self.root,
                destination / "fixture",
                ignore=lambda root, names: [
                    name for name in names if (Path(root) / name).is_socket()
                ],
            )
            raise TimeoutError(f"CLI timeout; private fixture retained at {destination}") from error
        assert process.returncode is not None
        return process.returncode, stdout.decode(), stderr.decode()

    async def submit(self) -> str:
        path = self.root / "task.json"
        path.write_text(json.dumps(self.spec()))
        code, stdout, stderr = await self.cli("run", "start", "--spec", str(path))
        self.assertEqual(code, 0, stderr)
        return str(UUID(stdout.strip()))

    async def test_help_version_and_invalid_spec_leave_no_state(self) -> None:
        for arguments in (("--help",), ("--version",), ("run", "attach", "--help")):
            code, _, _ = await self.cli(*arguments)
            self.assertEqual(code, 0)
            self.assertFalse(self.state.exists())
        invalid = self.root / "bad.json"
        invalid.write_text('{"brief":"invalid-secret-spec"}')
        code, stdout, stderr = await self.cli("run", "start", "--spec", str(invalid))
        self.assertEqual(code, 2)
        self.assertNotIn("invalid-secret-spec", stdout + stderr)
        self.assertFalse(self.state.exists())
        code, _, _ = await self.cli("--config", str(self.root / "missing.toml"), "run", "list")
        self.assertEqual(code, 2)
        self.assertFalse(self.state.exists())
        code, _, _ = await self.cli("run", "inspect", "bad-id")
        self.assertEqual(code, 2)

    async def test_missing_service_status_and_history_do_not_create_state(self) -> None:
        code, stdout, _ = await self.cli("run", "list")
        self.assertEqual((code, json.loads(stdout)), (0, []))
        self.assertEqual((await self.cli("supervisor", "status"))[0], 3)
        self.assertEqual((await self.cli("run", "cancel", str(uuid4())))[0], 3)
        self.assertFalse(self.state.exists())

    async def test_start_list_inspect_dedup_busy_and_selection_at_leaf(self) -> None:
        await self.launch()
        path = self.root / "task.json"
        path.write_text(json.dumps(self.spec()))
        identity = str(uuid4())
        code, stdout, stderr = await self.cli(
            "run", "start", "--spec", str(path), "--request-id", identity
        )
        self.assertEqual(code, 0, stderr)
        run_id = str(UUID(stdout.strip()))
        code, retried, stderr = await self.cli(
            "run", "start", "--spec", str(path), "--request-id", identity
        )
        self.assertEqual((code, retried.strip()), (0, run_id), stderr)
        code, stdout, _ = await self.cli("run", "list", "--state-dir", str(self.state))
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout)[0]["record"]["id"], run_id)
        code, stdout, _ = await self.cli("run", "inspect", run_id)
        self.assertEqual(code, 0)
        inspected = json.loads(stdout)
        self.assertIn("cleanup", inspected)
        self.assertIn("profiles", inspected)
        self.assertIn("validation", inspected)
        self.assertEqual(len(inspected["attempts"]), 1)
        self.assertEqual((await self.cli("run", "inspect", str(uuid4())))[0], 4)
        path = self.root / "task.json"
        self.assertEqual((await self.cli("run", "start", "--spec", str(path)))[0], 4)
        code, stdout, stderr = await self.cli("run", "cancel", run_id)
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(stdout)["acknowledged"])
        self.assertIn("cleanup", stderr)

    async def test_readonly_attach_ctrl_c_detaches_and_input_survives_cli_exit(self) -> None:
        client = await self.launch()
        run_id = await self.submit()
        pending = await self.pending(client, {"run_id": run_id})
        process = await self.process("run", "attach", run_id)
        assert process.stdout is not None
        async with asyncio.timeout(4):
            while b'"kind": "input_requested"' not in await process.stdout.readline():
                pass
        process.send_signal(signal.SIGINT)
        _, raw_stderr = await process.communicate()
        self.assertEqual(process.returncode, 130, raw_stderr.decode())
        inspected = await self.inspect(client, {"run_id": run_id})
        self.assertEqual(inspected["input_requests"][0]["record"]["id"], pending["id"])  # type: ignore[index]
        self.assertEqual(inspected["input_requests"][0]["record"]["status"], "pending")  # type: ignore[index]
        # A new CLI owns input only when explicitly enabled, then validates the same attempt.
        secret = b"cli-ephemeral-secret"
        code, stdout, stderr = await self.cli(
            "run", "attach", run_id, "--input", content=secret + b"\n"
        )
        self.assertEqual(code, 0, stderr)
        self.assertNotIn(secret.decode(), stdout + stderr)
        self.assertIn("Input delivery acknowledged", stderr)
        inspected = await self.inspect(client, {"run_id": run_id})
        self.assertEqual(inspected["run"]["record"]["state"], "succeeded")  # type: ignore[index]
        for path in self.state.rglob("*"):
            if path.is_file():
                self.assertNotIn(secret, path.read_bytes(), str(path))

    async def test_competing_input_owners_and_disconnect_release(self) -> None:
        client = await self.launch()
        run_id = await self.submit()
        await self.pending(client, {"run_id": run_id})
        first = await self.process("run", "attach", run_id, "--input")
        assert first.stderr is not None
        async with asyncio.timeout(4):
            while b"enter one response" not in await first.stderr.readline():
                pass
        code, _, _ = await self.cli("run", "attach", run_id, "--input", content=b"not-sent\n")
        self.assertEqual(code, 4)
        first.send_signal(signal.SIGINT)
        await first.communicate()
        self.assertEqual(first.returncode, 130)
        for _ in range(50):
            pending = await self.pending(client, {"run_id": run_id})
            if pending["input_owner_id"] is None:
                break
            await asyncio.sleep(0.02)
        self.assertIsNone(pending["input_owner_id"])
        self.assertEqual((await self.cli("run", "attach", run_id, "--input", content=b""))[0], 0)
        code, _, stderr = await self.cli("run", "attach", run_id, "--input", content=b"accepted\n")
        self.assertEqual(code, 0, stderr)

    async def test_completed_offline_replay_escapes_output_and_changes_no_database(self) -> None:
        await self.launch("complete")
        run_id = await self.submit()
        code, _, stderr = await self.cli("run", "attach", run_id)
        self.assertEqual(code, 0, stderr)
        with Database(self.state) as database:
            Store(database).events.append(
                Observation(
                    EventScope(UUID(run_id)),
                    Diagnostic("hostile", "\x1b[31m\r\u202e"),
                    datetime.now(UTC),
                    EventSource.ENGINE,
                )
            )
        await self.shutdown()
        database_path = self.state / "state.sqlite3"
        before = database_path.read_bytes()
        for command in (
            ("run", "list"),
            ("run", "inspect", run_id),
            ("run", "attach", run_id, "--no-follow"),
            ("run", "attach", run_id),
        ):
            code, stdout, stderr = await self.cli(*command)
            self.assertEqual(code, 0, stderr)
            self.assertNotIn("\x1b", stdout)
            self.assertNotIn("\u202e", stdout)
        self.assertEqual(before, database_path.read_bytes())
        self.assertFalse((self.state / "service" / "ipc.sock").exists())
        self.assertEqual((await self.cli("run", "attach", run_id, "--after", str(2**100)))[0], 2)
        self.assertEqual((await self.cli("run", "attach", run_id, "--no-follow", "--input"))[0], 2)

    async def test_unsupported_input_never_claims_or_sends_and_failed_run_exit_status(self) -> None:
        client = await self.launch("input-unsupported")
        run_id = await self.submit()
        request = await self.inspection(run_id)
        code, stdout, stderr = await self.cli(
            "run", "attach", run_id, "--input", content=b"unsupported-secret\n"
        )
        self.assertEqual(code, 4)
        self.assertNotIn("unsupported-secret", stdout + stderr)
        self.assertIsNone(request["owner_id"])
        self.assertEqual(request["status"], "closed")
        snapshot = await self.inspect(client, {"run_id": run_id})
        self.assertEqual(snapshot["input_requests"], [])
        self.assertEqual(snapshot["input_deliveries"], [])
        await client.request("cancel", {"run_id": run_id})
        code, _, _ = await self.cli("run", "attach", run_id)
        self.assertEqual(code, 5)

    async def test_supervisor_cli_start_status_stop_and_offline_live_history(self) -> None:
        # This service has no configured client; lifecycle operations launch no AI client.
        code, stdout, stderr = await self.cli("supervisor", "start")
        self.assertEqual(code, 0, stderr)
        identity = json.loads(stdout)["instance_id"]
        code, stdout, _ = await self.cli("supervisor", "status")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout)["instance_id"], identity)
        self.assertEqual(json.loads(stdout)["capacity"], 1)
        self.assertEqual((await self.cli("supervisor", "stop"))[0], 0)

    async def test_terminal_input_hides_response_and_restores_echo_after_detach(self) -> None:
        client = await self.launch()
        run_id = await self.submit()
        await self.pending(client, {"run_id": run_id})
        master, slave = pty.openpty()
        self.addCleanup(os.close, master)
        self.addCleanup(os.close, slave)
        original = termios.tcgetattr(slave)
        first = await self.process("run", "attach", run_id, "--input", stdin_fd=slave)
        assert first.stderr is not None
        async with asyncio.timeout(4):
            while b"enter one response" not in await first.stderr.readline():
                pass
        self.assertFalse(termios.tcgetattr(slave)[3] & termios.ECHO)
        first.send_signal(signal.SIGTERM)
        await asyncio.wait_for(first.communicate(), 4)
        self.assertEqual(first.returncode, 143)
        self.assertEqual(termios.tcgetattr(slave), original)
        second = await self.process("run", "attach", run_id, "--input", stdin_fd=slave)
        assert second.stderr is not None
        async with asyncio.timeout(4):
            while b"enter one response" not in await second.stderr.readline():
                pass
        secret = b"hidden-terminal-secret"
        os.write(master, secret + b"\n")
        stdout, stderr = await asyncio.wait_for(second.communicate(), 6)
        self.assertEqual(second.returncode, 0, stderr.decode())
        self.assertEqual(termios.tcgetattr(slave), original)
        os.set_blocking(master, False)
        try:
            echoed = os.read(master, 4096)
        except BlockingIOError:
            echoed = b""
        self.assertNotIn(secret, stdout + stderr + echoed)

    async def test_offline_nonterminal_history_does_not_replace_work(self) -> None:
        from ai_orchestrator.domain.models import Run, RunLimits

        with Database(self.state) as database:
            run = Run(uuid4(), "lost owner", RunLimits(1, 30, 4096), datetime.now(UTC))
            Store(database).runs.add(run)
        before = (self.state / "state.sqlite3").read_bytes()
        code, stdout, _ = await self.cli("run", "inspect", str(run.id))
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout)["run"]["record"]["state"], "pending")
        self.assertEqual((await self.cli("run", "attach", str(run.id), "--no-follow"))[0], 0)
        self.assertEqual((await self.cli("run", "attach", str(run.id)))[0], 3)
        self.assertFalse((self.state / "service").exists())
        self.assertEqual(before, (self.state / "state.sqlite3").read_bytes())

    async def test_explicit_configuration_matches_and_changes_require_restart(self) -> None:
        path = self.root / "config.toml"
        path.write_text("")
        code, stdout, stderr = await self.cli("supervisor", "start", "--config", str(path))
        self.assertEqual(code, 0, stderr)
        instance = json.loads(stdout)["instance_id"]
        code, stdout, stderr = await self.cli("--config", str(path), "supervisor", "status")
        self.assertEqual(code, 0, stderr)
        self.assertEqual(json.loads(stdout)["instance_id"], instance)
        path.write_text("[terminal]\nrows = 25\n")
        self.assertEqual((await self.cli("supervisor", "status", "--config", str(path)))[0], 2)
        self.assertEqual((await self.cli("supervisor", "start", "--config", str(path)))[0], 2)
        code, stdout, _ = await self.cli("supervisor", "status")
        self.assertEqual(code, 0)
        self.assertEqual(json.loads(stdout)["instance_id"], instance)

    async def test_lost_ipc_reply_is_unavailable_not_successful_input_detach(self) -> None:
        seen = []

        async def disconnected(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
            try:
                status = await receive(reader)
                await send(writer, {"version": 1, "id": status["id"], "result": {}})
                submission = await receive(reader)
                seen.append(submission["id"])
            finally:
                writer.close()  # Simulate an ambiguous start reply; never launch anything.
                await writer.wait_closed()

        path = self.root / "task.json"
        path.write_text(json.dumps(self.spec()))
        identity = str(uuid4())
        with Ownership(self.state) as ownership:
            server = await asyncio.start_unix_server(disconnected, sock=ownership.listener())
            async with server:
                code, stdout, stderr = await self.cli(
                    "run", "start", "--spec", str(path), "--request-id", identity
                )
        self.assertEqual(code, 3)
        self.assertEqual(stdout, "")
        self.assertEqual(seen, [identity])
        self.assertIn(identity, stderr)
