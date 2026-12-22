"""Separate-process acceptance of ownership, private IPC, detach, and crash holds."""

import asyncio
import json
import os
import signal
import socket
import sqlite3
import struct
import subprocess
import sys
import tempfile
import time
from datetime import UTC, datetime
from pathlib import Path
from unittest import IsolatedAsyncioTestCase
from uuid import UUID, uuid4

from ai_orchestrator.domain.events import Diagnostic, EventScope, EventSource, Observation
from ai_orchestrator.domain.models import Run, RunLimits
from ai_orchestrator.orchestration.ipc import (
    MAX_MESSAGE,
    Client,
    Ownership,
    ProtocolError,
    endpoint,
    receive,
    send,
)
from ai_orchestrator.orchestration.submission import TaskSpec
from ai_orchestrator.orchestration.supervisor import ensure_running
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import SCHEMA_VERSION, Database, _initial_migration
from ai_orchestrator.storage.repositories import Store


class SupervisorFixture(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        asyncio.get_running_loop().slow_callback_duration = 1.0
        self.state = self.root / "s"
        self.clients: list[Client] = []
        self.source = self.root / "repo"
        self.source.mkdir()
        git(self.source, "init", "-q")
        git(self.source, "config", "user.email", "fixture@example.invalid")
        git(self.source, "config", "user.name", "Fixture")
        (self.source / "code.txt").write_text("original\n")
        git(self.source, "add", ".")
        git(self.source, "commit", "-qm", "initial")
        self.environment = dict(os.environ)
        self.environment["PYTHONPATH"] = os.pathsep.join(
            (
                str(Path(__file__).parent),
                str(Path(__file__).parents[1] / "src"),
            )
        )
        self.addAsyncCleanup(self.shutdown)
        probe = socket.socket(socket.AF_UNIX)
        try:
            probe.bind(str(self.root / "probe.sock"))
        except PermissionError:
            self.skipTest("outer sandbox denies Unix socket binding")
        finally:
            probe.close()

    async def connect(self) -> Client:
        client = await Client.connect(self.state)
        self.clients.append(client)
        return client

    async def launch(self, scenario: str = "input-wait") -> Client:
        # The fixture is an explicit trusted dependency, never a protocol parameter.
        command = (sys.executable, "-m", "fixtures.supervisor_service", str(self.state), scenario)
        from unittest.mock import patch

        with patch.dict(os.environ, self.environment):
            client = await ensure_running(self.state, launch=command)
        self.clients.append(client)
        return client

    async def shutdown(self) -> None:
        for client in self.clients:
            try:
                await client.close()
            except (OSError, RuntimeError):
                pass
        try:
            client = await Client.connect(self.state)
            await client.request("stop")
            await client.close()
        except (OSError, ValueError):
            return
        for _ in range(100):
            if not endpoint(self.state).exists():
                return
            await asyncio.sleep(0.05)
        self.fail("supervisor failed to stop and release ownership")

    def spec(self) -> dict[str, object]:
        return TaskSpec.from_mapping(
            {
                "schema_version": 1,
                "repository": str(self.source),
                "base_revision": "HEAD",
                "brief": "fixture task",
                "artifact_paths": ["result.txt"],
                "client_profile": "fixture",
                "checks": [],
            },
            base_dir=self.root,
        ).to_mapping()

    async def start(self, client: Client, identity: UUID | None = None) -> dict[str, object]:
        response = await client.request(
            "start",
            {"spec": self.spec()},
            request_id=identity,
        )
        self.assertNotIn("error", response, response)
        result = response["result"]
        assert isinstance(result, dict)
        return result

    async def inspect(self, client: Client, run: dict[str, object]) -> dict[str, object]:
        response = await client.request("inspect", {"run_id": run["run_id"]})
        self.assertNotIn("error", response, response)
        result = response["result"]
        assert isinstance(result, dict)
        return result

    async def pending(self, client: Client, run: dict[str, object]) -> dict[str, object]:
        for _ in range(100):
            inspected = await self.inspect(client, run)
            requests = inspected["input_requests"]
            assert isinstance(requests, list)
            if requests:
                return dict(requests[0]["record"])
            await asyncio.sleep(0.02)
        self.fail("input request did not arrive")


class SupervisorTests(SupervisorFixture):
    async def test_completion_confirmation_is_separate_from_input_and_validation(self) -> None:
        client = await self.launch("manual")
        run = await self.start(client)
        async with asyncio.timeout(5):
            while True:
                snapshot = await self.inspect(client, run)
                records = snapshot["inspection_requests"]
                assert isinstance(records, list)
                if records:
                    request = records[0]
                    break
                await asyncio.sleep(0.02)
        params = {"run_id": run["run_id"], "request_id": request["id"]}
        self.assertNotIn("error", await client.request("inspection_claim", params, version=2))
        action = {**params, "cursor": request["evidence_cursor"]}
        self.assertIn(
            "error",
            await client.request(
                "inspection_action", {**action, "action": "confirm_completion"}, version=2
            ),
        )
        self.assertIn(
            "error", await client.request("inspection_action", {**action, "action": []}, version=2)
        )
        self.assertIn(
            "error",
            await client.request(
                "inspection_action", {**action, "cursor": True, "action": "wait"}, version=2
            ),
        )
        self.assertNotIn("error", await client.request("confirm_completion", action, version=2))
        snapshot = await self.inspect(client, run)
        self.assertEqual(snapshot["input_deliveries"], [])
        records = snapshot["inspection_requests"]
        assert isinstance(records, list)
        self.assertEqual(records[0]["decision"], "confirm_completion")
        attempts = snapshot["attempts"]
        assert isinstance(attempts, list)
        self.assertEqual(attempts[0]["record"]["state"], "running")
        self.assertIsNone(attempts[0]["record"]["result"])
        self.assertNotIn("error", await client.request("cancel", {"run_id": run["run_id"]}))

    async def test_versioned_inspection_rejects_legacy_and_unknown_operations(self) -> None:
        client = await self.launch()
        self.assertEqual((await client.request("manual_input"))["error"], "unsupported_operation")
        self.assertEqual((await client.request("nonexistent"))["error"], "unsupported_operation")
        self.assertEqual(
            (await client.request("status", version=9))["error"], "unsupported_version"
        )
        self.assertNotIn("error", await client.request("status", version=2))

    async def test_simultaneous_ensure_single_owner_and_private_endpoint(self) -> None:
        first, second = await asyncio.gather(self.launch(), self.launch())
        a, b = await first.request("status"), await second.request("status")
        self.assertEqual(a["result"], b["result"])
        self.assertEqual(endpoint(self.state).stat().st_mode & 0o777, 0o600)
        self.assertEqual(endpoint(self.state).parent.stat().st_mode & 0o777, 0o700)
        with self.assertRaises(RuntimeError), Ownership(self.state):
            pass

    async def test_lost_start_reply_deduplicates_and_input_disconnect_releases(self) -> None:
        submitter = await self.launch()
        request_id = uuid4()
        await send(
            submitter.writer,
            {
                "version": 1,
                "id": str(request_id),
                "method": "start",
                "params": {"spec": self.spec()},
            },
        )
        await submitter.close()  # No start reply consumed; execution must survive.
        observer = await self.connect()
        run = await self.start(observer, request_id)
        self.assertEqual(run, await self.start(observer, request_id))
        listed = await observer.request("list", {"after": ""})
        assert isinstance(listed["result"], list)
        self.assertEqual(len(listed["result"]), 1)
        pending = await self.pending(observer, run)
        owner = await self.connect()
        params = {"run_id": run["run_id"], "request_id": pending["id"]}
        self.assertNotIn("error", await owner.request("claim", params))
        self.assertIn("error", await observer.request("claim", params))
        await owner.close()
        for _ in range(50):
            response = await observer.request("claim", params)
            if "error" not in response:
                break
            await asyncio.sleep(0.02)
        self.assertNotIn("error", response)
        secret = "ephemeral-response-secret"
        self.assertNotIn("error", await observer.request("respond", {**params, "content": secret}))
        for _ in range(100):
            inspected = await self.inspect(observer, run)
            record = inspected["run"]
            assert isinstance(record, dict)
            if record["record"]["state"] in {"succeeded", "failed"}:
                break
            await asyncio.sleep(0.03)
        self.assertEqual(record["record"]["state"], "succeeded")  # type: ignore[index]
        self.assertEqual((self.source / "code.txt").read_text(), "original\n")
        for path in self.state.rglob("*"):
            if path.is_file():
                self.assertNotIn(secret.encode(), path.read_bytes(), str(path))
        conflict = self.spec()
        conflict["brief"] = "different"
        self.assertEqual(
            (await observer.request("start", {"spec": conflict}, request_id=request_id))["error"],
            "request_id_conflict",
        )
        # Request identity remains durable across a clean supervisor restart.
        await self.shutdown()
        restarted = await self.launch()
        self.assertEqual(run, await self.start(restarted, request_id))

    async def test_committed_cursor_replay_then_live_follow_and_cancel(self) -> None:
        client = await self.launch()
        run = await self.start(client)
        await self.pending(client, run)
        self.assertIn(
            "error", await client.request("subscribe", {"run_id": run["run_id"], "after": 2**100})
        )
        subscription = await self.connect()
        self.assertNotIn(
            "error", await subscription.request("subscribe", {"run_id": run["run_id"], "after": 0})
        )
        first = await receive(subscription.reader)
        cursor = first["result"]["event"]["id"]  # type: ignore[index]
        await subscription.close()
        subscription = await self.connect()
        await subscription.request("subscribe", {"run_id": run["run_id"], "after": cursor})
        cancelled = await client.request("cancel", {"run_id": run["run_id"]})
        self.assertNotIn("error", cancelled)
        ids = []
        for _ in range(100):
            event = (await receive(subscription.reader))["result"]["event"]  # type: ignore[index]
            ids.append(event["id"])
            if event["kind"] == "cleanup_observed":
                break
        self.assertTrue(ids)
        self.assertEqual(ids, sorted(set(ids)))
        self.assertGreater(ids[0], cursor)
        self.assertEqual(event["kind"], "cleanup_observed")

    async def test_invalid_messages_do_not_break_service(self) -> None:
        client = await self.launch()
        for message in (
            {"version": 99, "id": str(uuid4()), "method": "status", "params": {}},
            {"version": 1, "id": "invalid", "method": "status", "params": {}},
            {"version": 1, "id": str(uuid4()), "method": "status", "params": {"extra": 1}},
        ):
            await send(client.writer, message)
            self.assertIn("error", await receive(client.reader))
        bad = await self.connect()
        bad.writer.write(struct.pack("!I", MAX_MESSAGE + 1))
        await bad.writer.drain()
        # Oversized framing is rejected without allocating/reading the claimed body.
        with self.assertRaises((asyncio.IncompleteReadError, ProtocolError)):
            await receive(bad.reader)
        self.assertNotIn("error", await client.request("status"))
        self.assertIn("error", await client.request("inspect", {"run_id": str(uuid4())}))

    async def test_stale_socket_requires_lock_and_unsafe_endpoints_are_rejected(self) -> None:
        path = endpoint(self.state)
        path.symlink_to(self.source / "code.txt")
        with self.assertRaises(PermissionError), Ownership(self.state):
            pass
        path.unlink()
        path.write_text("not a socket")
        path.chmod(0o600)
        with self.assertRaises(PermissionError), Ownership(self.state):
            pass
        path.unlink()
        with self.assertRaises(ValueError):
            endpoint(self.root / ("x" * 100))

    async def test_owner_loss_blocks_new_execution_and_preserves_request(self) -> None:
        # Kill a supervisor with a durable unresolved reservation, before any PTY exists.
        # No worker PID is signaled or adopted by the replacement service.
        command = (
            sys.executable,
            "-m",
            "ai_orchestrator.orchestration.supervisor",
            "--state-dir",
            str(self.state),
        )
        process = subprocess.Popen(
            command,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            start_new_session=True,
        )
        self.addCleanup(lambda: process.poll())
        for _ in range(100):
            try:
                client = await self.connect()
                await client.request("status")
                break
            except (OSError, ValueError):
                await asyncio.sleep(0.02)
        identity = str(uuid4())
        with Database(self.state) as db, db.transaction():
            db.connection.execute(
                "INSERT INTO start_requests(id,digest) VALUES (?,?)",
                (identity, TaskSpec.from_mapping(self.spec(), base_dir=self.root).fingerprint()),
            )
        os.kill(process.pid, signal.SIGKILL)  # Live Popen identity owned by this test only.
        await asyncio.to_thread(process.wait, 5)
        replacement = await self.launch()
        status = await replacement.request("status")
        self.assertTrue(status["result"]["reconciliation_required"])  # type: ignore[index]
        self.assertEqual(
            (await replacement.request("start", {"spec": self.spec()}))["error"],
            "reconciliation_required",
        )
        self.assertEqual(
            (await replacement.request("start", {"spec": self.spec()}, request_id=UUID(identity)))[
                "error"
            ],
            "reconciliation_required",
        )
        with Database(self.state) as db:
            self.assertEqual(db.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 0)

    async def test_forward_migration_preserves_version_one_data(self) -> None:
        self.state.mkdir(mode=0o700)
        path = self.state / "state.sqlite3"
        connection = sqlite3.connect(path)
        connection.executescript(_initial_migration())
        connection.execute("INSERT INTO schema_migrations VALUES (1,'fixture')")
        connection.execute("PRAGMA user_version=1")
        connection.commit()
        connection.close()
        path.chmod(0o600)
        with Database(self.state) as db:
            self.assertEqual(
                db.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )
            self.assertEqual(
                db.connection.execute("SELECT count(*) FROM schema_migrations").fetchone()[0],
                SCHEMA_VERSION,
            )
            db.connection.execute("SELECT * FROM start_requests")

    async def test_submitting_process_exits_while_same_attempt_keeps_running(self) -> None:
        spec_path = self.root / "task.json"
        spec_path.write_text(json.dumps(self.spec()))
        script = """
import asyncio, json, sys
from pathlib import Path
from ai_orchestrator.orchestration.supervisor import ensure_running
async def main():
    state = Path(sys.argv[1])
    command = (sys.executable, '-m', 'fixtures.supervisor_service', str(state), 'input-wait')
    client = await ensure_running(state, launch=command)
    result = await client.request('start', {'spec': json.loads(Path(sys.argv[2]).read_text())})
    print(json.dumps(result), flush=True)
    await client.close()
asyncio.run(main())
"""
        process = subprocess.Popen(
            (sys.executable, "-c", script, str(self.state), str(spec_path)),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            env=self.environment,
        )
        stdout, stderr = await asyncio.to_thread(process.communicate, timeout=10)
        self.assertEqual(process.returncode, 0, stderr.decode())
        response = json.loads(stdout)
        self.assertNotIn("error", response)
        run = response["result"]
        client = await self.connect()
        pending = await self.pending(client, run)
        inspected = await self.inspect(client, run)
        attempts = inspected["attempts"]
        assert isinstance(attempts, list)
        self.assertEqual(attempts[0]["record"]["owner"]["attempt_id"], run["attempt_id"])
        self.assertEqual(pending["status"], "pending")
        self.assertNotIn("error", await client.request("cancel", {"run_id": run["run_id"]}))

    async def test_shutdown_cancels_owned_execution_before_releasing_socket(self) -> None:
        client = await self.launch()
        run = await self.start(client)
        await self.pending(client, run)
        await self.shutdown()
        with Database(self.state) as db:
            store = Store(db)
            attempt = store.attempts.get(UUID(str(run["attempt_id"])))
            self.assertEqual(attempt.state.value, "cancelled")
            cleanup = [
                event
                for event in store.events.list(UUID(str(run["run_id"])))
                if event.to_dict()["kind"] == "cleanup_observed"
            ]
            self.assertTrue(cleanup[-1].to_dict()["payload"]["group_absent"])  # type: ignore[index]
            self.assertTrue(cleanup[-1].to_dict()["payload"]["descriptors_closed"])  # type: ignore[index]

    async def test_nonterminal_history_blocks_new_start_without_replacing_attempt(self) -> None:
        with Database(self.state) as db:
            run = Run(uuid4(), "lost owner", RunLimits(1, 30, 4096), datetime.now(UTC))
            Store(db).runs.add(run)
        client = await self.launch()
        status = await client.request("status")
        self.assertTrue(status["result"]["reconciliation_required"])  # type: ignore[index]
        rejected = await client.request("start", {"spec": self.spec()})
        self.assertEqual(rejected["error"], "reconciliation_required")
        inspected = await self.inspect(client, {"run_id": str(run.id)})
        self.assertEqual(inspected["run"]["record"]["state"], "pending")  # type: ignore[index]
        with Database(self.state) as db:
            self.assertEqual(db.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 1)
            self.assertEqual(
                db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 0
            )

    async def test_slow_subscriber_disconnects_without_blocking_cancel_or_replay(self) -> None:
        client = await self.launch()
        run = await self.start(client)
        await self.pending(client, run)
        with Database(self.state) as db, db.transaction():
            store = Store(db)
            for _ in range(200):
                store.events.append(
                    Observation(
                        EventScope(UUID(str(run["run_id"]))),
                        Diagnostic("bulk", "x" * 20000),
                        datetime.now(UTC),
                        EventSource.ENGINE,
                    )
                )
        slow = await self.connect()
        await slow.request("subscribe", {"run_id": run["run_id"], "after": 0})
        await asyncio.sleep(0.1)
        self.assertNotIn("error", await client.request("cancel", {"run_id": run["run_id"]}))
        await asyncio.sleep(5.2)  # Service write deadline is five seconds, with bounded buffering.
        self.assertNotIn("error", await client.request("status"))  # Idle commands stay connected.
        # The server disconnected before this consumer resumed.
        # Unread committed rows remain replayable.
        sent = []
        async with asyncio.timeout(3):
            while True:
                try:
                    message = await receive(slow.reader)
                except asyncio.IncompleteReadError:
                    break
                sent.append(message["result"]["event"]["id"])  # type: ignore[index]
        self.assertTrue(sent)
        self.assertLess(len(sent), 200)
        replay = await self.connect()
        await replay.request("subscribe", {"run_id": run["run_id"], "after": sent[-1]})
        next_message = await receive(replay.reader)
        self.assertGreater(next_message["result"]["event"]["id"], sent[-1])  # type: ignore[index]

    async def test_readiness_wait_is_bounded(self) -> None:
        before = time.monotonic()
        with self.assertRaises(TimeoutError):
            await ensure_running(self.state, timeout=0.15, launch=(sys.executable, "-c", "pass"))
        self.assertLess(time.monotonic() - before, 1.0)

    async def test_shutdown_refuses_unresolved_owned_cleanup(self) -> None:
        process = subprocess.Popen(
            (
                sys.executable,
                "-m",
                "fixtures.supervisor_service",
                str(self.state),
                "complete-unknown",
            ),
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            env=self.environment,
            start_new_session=True,
        )
        try:
            async with asyncio.timeout(5):
                while True:
                    try:
                        client = await self.connect()
                        break
                    except OSError:
                        await asyncio.sleep(0.02)
            run = await self.start(client)
            for _ in range(100):
                status = await client.request("status")
                result = status["result"]
                assert isinstance(result, dict)
                if not result["active"]:
                    break
                await asyncio.sleep(0.02)
            assert isinstance(result, dict)
            self.assertFalse(result["active"])
            self.assertEqual((await client.request("stop"))["error"], "cleanup_unresolved")
            self.assertNotIn("error", await client.request("inspect", {"run_id": run["run_id"]}))
            self.assertIn("error", await client.request("start", {"spec": self.spec()}))
            self.assertIsNone(process.poll())
        finally:
            # Test-owned live Popen, after the controlled fake has exited. No saved worker IDs.
            process.kill()
            await asyncio.to_thread(process.wait, 5)

    async def test_history_list_pages_stay_within_frame_limit(self) -> None:
        expected = set()
        with Database(self.state) as db, db.transaction():
            store = Store(db)
            for _ in range(64):
                run = Run(uuid4(), "x" * 16000, RunLimits(1, 30, 4096), datetime.now(UTC))
                store.runs.add(run)
                expected.add(str(run.id))
        client = await self.launch()
        cursor = ""
        seen: list[str] = []
        while True:
            response = await client.request("list", {"after": cursor})
            page = response["result"]
            assert isinstance(page, list)
            if not page:
                break
            self.assertLess(len(json.dumps(response).encode()), MAX_MESSAGE)
            seen.extend(item["record"]["id"] for item in page)
            cursor = seen[-1]
        self.assertEqual(set(seen), expected)
        self.assertEqual(len(seen), len(expected))


class GraphSupervisorTests(SupervisorFixture):
    def graph(self) -> dict[str, object]:
        return {
            "schema_version": 2,
            "goal": "Pool IPC fixture",
            "repository": str(self.source),
            "base_revision": "HEAD",
            "client_profile": "fixture",
            "tasks": [
                {"key": "a", "brief": "fixture task", "artifact_paths": ["result.txt"]},
                {"key": "b", "brief": "fixture task", "artifact_paths": ["result.txt"]},
                {
                    "key": "c",
                    "brief": "fixture task",
                    "artifact_paths": ["result.txt"],
                    "dependencies": ["a", "b"],
                },
            ],
        }

    async def test_graph_ipc_overlap_reconnect_input_selection_and_cancel(self) -> None:
        client = await self.launch()
        identity = uuid4()
        started = await client.request("start", {"spec": self.graph()}, request_id=identity)
        self.assertNotIn("error", started)
        self.assertEqual(
            started, await client.request("start", {"spec": self.graph()}, request_id=identity)
        )
        run = started["result"]
        assert isinstance(run, dict)
        self.assertTrue(run["admitted"])
        async with asyncio.timeout(10):
            while True:
                inspected = await self.inspect(client, run)
                requests = inspected["input_requests"]
                assert isinstance(requests, list)
                if len(requests) == 2:
                    break
                await asyncio.sleep(0.02)
        status = await client.request("status")
        self.assertEqual(status["result"]["capacity"], 2)  # type: ignore[index]
        self.assertEqual(status["result"]["occupied_sessions"], 2)  # type: ignore[index]
        self.assertEqual(len(inspected["attempts"]), 2)  # type: ignore[arg-type]
        self.assertEqual(len(inspected["tasks"]), 3)  # type: ignore[arg-type]
        subscription = await self.connect()
        await subscription.request("subscribe", {"run_id": run["run_id"], "after": 0})
        cursor = (await receive(subscription.reader))["result"]["event"]["id"]  # type: ignore[index]
        await subscription.close()
        observer = await self.connect()
        await observer.request("subscribe", {"run_id": run["run_id"], "after": cursor})
        replay = (await receive(observer.reader))["result"]["event"]  # type: ignore[index]
        self.assertGreater(replay["id"], cursor)
        first, second = requests
        first_params = {"run_id": run["run_id"], "request_id": first["record"]["id"]}
        second_params = {"run_id": run["run_id"], "request_id": second["record"]["id"]}
        self.assertNotIn("error", await client.request("claim", first_params))
        self.assertIn("error", await client.request("respond", {**second_params, "content": "x"}))
        self.assertNotIn("error", await client.request("cancel", {"run_id": run["run_id"]}))
        async with asyncio.timeout(10):
            while True:
                inspected = await self.inspect(client, run)
                record = inspected["run"]
                assert isinstance(record, dict)
                if record["record"]["state"] == "cancelled":
                    break
                await asyncio.sleep(0.02)
        with Database(self.state) as db:
            self.assertEqual(
                db.connection.execute(
                    "SELECT count(*) FROM dispatch_reservations WHERE state!='released'"
                ).fetchone()[0],
                0,
            )
            self.assertEqual(
                db.connection.execute("SELECT count(*) FROM attempts").fetchone()[0], 2
            )
