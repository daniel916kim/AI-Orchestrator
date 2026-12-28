"""Kill a real supervisor process at lifecycle boundaries, then restart and recover.

Client behaviour is the deterministic fixture, so this is injected-fault evidence
about the production supervisor, IPC and storage, not about any AI client.
"""

import asyncio
import json
import os
import subprocess
import sys
from typing import Any
from unittest import skipUnless
from uuid import uuid4

from test_supervisor import SupervisorFixture

from ai_orchestrator.orchestration.ipc import Client
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import Database


class CrashRecoveryTests(SupervisorFixture):
    async def asyncSetUp(self) -> None:
        await super().asyncSetUp()
        (self.source / "code.txt").write_text("uncommitted user edit\n")
        (self.source / "untracked.txt").write_text("user file\n")
        self.source_state = self.snapshot()
        self.control = subprocess.Popen([sys.executable, "-c", "import time; time.sleep(60)"])
        self.addCleanup(self.control.wait)
        self.addCleanup(self.control.kill)

    def snapshot(self) -> tuple[bytes, ...]:
        return (
            git(self.source, "rev-parse", "HEAD"),
            git(self.source, "status", "--porcelain"),
            git(self.source, "diff"),
            (self.source / "untracked.txt").read_bytes(),
        )

    async def service(self, scenario: str) -> tuple["subprocess.Popen[bytes]", Client]:
        process = subprocess.Popen(
            [sys.executable, "-m", "fixtures.supervisor_service", str(self.state), scenario],
            env=self.environment,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        )
        self.addCleanup(process.wait)
        self.addCleanup(process.kill)
        async with asyncio.timeout(15):
            while True:
                try:
                    client = await Client.connect(self.state)
                    break
                except (OSError, ValueError):
                    self.assertIsNone(process.poll(), "fixture supervisor exited")
                    await asyncio.sleep(0.05)
        self.clients.append(client)
        return process, client

    def graph(self, *, combined: list[str] | None = None) -> dict[str, object]:
        mapping: dict[str, object] = {
            "schema_version": 2,
            "goal": "Recovery acceptance",
            "repository": str(self.source),
            "base_revision": "HEAD",
            "client_profile": "fixture",
            "tasks": [{"key": "only", "brief": "fixture task", "artifact_paths": ["result.txt"]}],
        }
        if combined is not None:
            mapping["combined_checks"] = [{"name": "combined", "argv": combined}]
        return mapping

    async def until(self, predicate: Any) -> None:
        async with asyncio.timeout(20):
            while not predicate():
                await asyncio.sleep(0.02)

    def rows(self, query: str) -> list[tuple[Any, ...]]:
        with Database(self.state, read_only=True) as database:
            return [tuple(row) for row in database.connection.execute(query)]

    def submitted(self) -> bool:
        """The client confirmed it; the earlier intent record still says unknown."""
        return any(
            json.loads(payload)["state"] == "submitted"
            for (payload,) in self.rows(
                "SELECT payload FROM events WHERE kind='submission_observed'"
            )
        )

    def effects(self) -> tuple[list[tuple[Any, ...]], ...]:
        """Rows that would grow or change if anything were relaunched or replayed."""
        return tuple(
            self.rows(f"SELECT * FROM {table} ORDER BY rowid")
            for table in ("attempts", "sessions", "input_deliveries", "integration_steps")
        )

    async def records(self, client: Client) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        after = ""
        while True:
            response = await client.request(
                "recovery_inspect", {"run_id": None, "after": after}, version=3
            )
            page: Any = response["result"]
            found += page["records"]
            if not page.get("next"):
                return found
            after = page["next"]

    async def reconcile(self, client: Client) -> list[dict[str, Any]]:
        """Request every exact resolution until no further hold can be cleared."""
        while True:
            progressed = False
            for record in await self.records(client):
                if record["hold"]:
                    response = await client.request(
                        "recovery_reconcile",
                        {"recovery_id": record["id"], "expected_revision": record["revision"]},
                        version=3,
                    )
                    progressed |= "error" not in response
            if not progressed:
                return [record for record in await self.records(client) if record["hold"]]

    def running_commands(self, token: str) -> list[str]:
        listing = subprocess.run(
            ["ps", "-axww", "-o", "command="], capture_output=True, check=True, timeout=5
        ).stdout.decode("utf-8", "replace")
        return [line for line in listing.splitlines() if token in line]

    def confined_checks(self, token: str) -> int:
        """Checks past their launcher; the PTY anchor also carries the argument list."""
        wrappers = ("_pty_child.py", "_linux_check.py", "sandbox-exec")
        return sum(
            not any(name in line for name in wrappers) for line in self.running_commands(token)
        )

    async def crash_and_restart(
        self, process: "subprocess.Popen[bytes]", client: Client
    ) -> tuple[Client, tuple[list[tuple[Any, ...]], ...]]:
        process.kill()
        process.wait(timeout=5)
        await client.close()
        before = self.effects()
        # Owned client processes must end with their supervisor.
        workspaces = str(self.state)
        await self.until(lambda: not self.running_commands(workspaces))
        _, restarted = await self.service("hang")
        return restarted, before

    async def assert_preserved(
        self, client: Client, before: tuple[list[tuple[Any, ...]], ...]
    ) -> list[dict[str, Any]]:
        records = await self.records(client)
        self.assertTrue(any(record["hold"] for record in records))
        self.assertEqual(self.effects(), before)
        self.assertNotIn(("succeeded",), self.rows("SELECT state FROM runs"))
        self.assertIsNone(self.control.poll())
        self.assertEqual(self.snapshot(), self.source_state)
        return records

    async def assert_fenced(self, client: Client) -> None:
        """Unprovable ownership keeps the launch fence; nothing can waive it."""
        self.assertTrue(await self.reconcile(client))
        response = await client.request("start", {"spec": self.graph()}, request_id=uuid4())
        self.assertEqual(response.get("error"), "reconciliation_required", response)
        self.assertNotIn(("succeeded",), self.rows("SELECT state FROM runs"))
        self.assertEqual(self.snapshot(), self.source_state)

    async def test_admission_crash_reconciles_and_permits_only_an_explicit_run(self) -> None:
        process, client = await self.service("admission-wait")
        request = asyncio.create_task(
            client.request("start", {"spec": self.spec()}, request_id=uuid4())
        )
        await self.until((self.state / "admission-ready.json").exists)
        process.kill()
        process.wait(timeout=5)
        await asyncio.gather(request, return_exceptions=True)
        await client.close()
        _, restarted = await self.service("hang")
        await self.assert_preserved(restarted, self.effects())
        self.assertEqual(await self.reconcile(restarted), [])
        self.assertEqual(self.rows("SELECT count(*) FROM runs"), [(0,)])
        response = await restarted.request("start", {"spec": self.graph()}, request_id=uuid4())
        self.assertNotIn("error", response, response)
        await self.until(lambda: self.rows("SELECT count(*) FROM sessions") == [(1,)])
        result: Any = response["result"]
        await restarted.request("cancel", {"run_id": result["run_id"]})
        await self.until(lambda: self.rows("SELECT state FROM runs") == [("cancelled",)])

    async def test_submitted_execution_crash_stays_interrupted_and_fenced(self) -> None:
        process, client = await self.service("hang")
        await client.request("start", {"spec": self.graph()}, request_id=uuid4())
        await self.until(self.submitted)
        restarted, before = await self.crash_and_restart(process, client)
        records = await self.assert_preserved(restarted, before)
        self.assertIn("attempts", {record["resource_kind"] for record in records})
        await self.assert_fenced(restarted)

    async def test_claimed_input_crash_invalidates_the_claim_without_replay(self) -> None:
        process, client = await self.service("input-wait")
        response = await client.request("start", {"spec": self.graph()}, request_id=uuid4())
        result: Any = response["result"]
        await self.until(lambda: self.rows("SELECT count(*) FROM input_requests") == [(1,)])
        ((identity,),) = self.rows("SELECT id FROM input_requests")
        params = {"run_id": result["run_id"], "request_id": identity}
        self.assertNotIn("error", await client.request("claim", params))
        restarted, before = await self.crash_and_restart(process, client)
        records = await self.assert_preserved(restarted, before)
        (lost,) = [r for r in records if r["resource_kind"] == "input_requests"]
        self.assertFalse(lost["actionable"])
        self.assertIn("error", await restarted.request("claim", params))
        self.assertIn(
            "error", await restarted.request("respond", {**params, "content": "late reply"})
        )
        self.assertEqual(self.effects(), before)
        await self.assert_fenced(restarted)

    async def test_integration_crash_preserves_checkpoint_without_rerunning(self) -> None:
        process, client = await self.service("integration-wait")
        await client.request("start", {"spec": self.graph()}, request_id=uuid4())
        await self.until((self.state / "integration-ready.json").exists)
        checkpoint = self.rows("SELECT checkpoint FROM integrations")
        restarted, before = await self.crash_and_restart(process, client)
        records = await self.assert_preserved(restarted, before)
        self.assertIn("integrations", {record["resource_kind"] for record in records})
        await self.assert_fenced(restarted)
        self.assertEqual(self.rows("SELECT checkpoint FROM integrations"), checkpoint)

    async def test_combined_check_crash_reports_incomplete_validation(self) -> None:
        process, client = await self.service("combined-wait")
        await client.request("start", {"spec": self.graph(combined=["tool"])}, request_id=uuid4())
        await self.until((self.state / "combined-ready.json").exists)
        results = self.rows("SELECT * FROM combined_check_results")
        restarted, before = await self.crash_and_restart(process, client)
        records = await self.assert_preserved(restarted, before)
        self.assertIn("run_validations", {record["resource_kind"] for record in records})
        await self.assert_fenced(restarted)
        self.assertEqual(self.rows("SELECT * FROM combined_check_results"), results)

    @skipUnless(
        os.environ.get("AI_ORCHESTRATOR_NATIVE_CHECKS") == "1", "opt-in native sandbox checks"
    )
    async def test_native_check_process_does_not_outlive_a_killed_supervisor(self) -> None:
        token = f"native-check-{uuid4()}"
        argv = [sys.executable, "-B", "-c", "import time; time.sleep(30)", token]
        process, client = await self.service("combined-native")
        await client.request("start", {"spec": self.graph(combined=argv)}, request_id=uuid4())
        await self.until(lambda: self.confined_checks(token) == 1)
        process.kill()
        process.wait(timeout=5)
        await client.close()
        await self.until(lambda: not self.running_commands(token))
        self.assertIsNone(self.control.poll())
        _, restarted = await self.service("hang")
        rows = self.rows("SELECT evidence FROM combined_check_results")
        self.assertEqual(json.loads(rows[0][0])["reason"], "check_running")
        await self.assert_fenced(restarted)

    @skipUnless(
        os.environ.get("AI_ORCHESTRATOR_CONTAINER_IMAGE"), "opt-in local container image required"
    )
    async def test_container_execution_crash_clears_holds_and_accepts_a_new_run(self) -> None:
        self.addCleanup(self.remove_scopes)
        process, client = await self.service("container-hang")
        await client.request("start", {"spec": self.graph()}, request_id=uuid4())
        await self.until(self.submitted)
        (identity,) = self.containers()
        self.assertTrue(self.running_containers(identity))
        process.kill()
        process.wait(timeout=5)
        await client.close()
        before = self.effects()
        _, restarted = await self.service("container-complete")
        # Startup removes the verified abandoned container without any request.
        await self.until(lambda: not self.running_containers(identity))
        self.assertEqual(self.effects(), before)
        self.assertEqual(await self.reconcile(restarted), [])
        self.assertEqual(self.rows("SELECT state FROM runs"), [("interrupted",)])
        response = await restarted.request("start", {"spec": self.graph()}, request_id=uuid4())
        self.assertNotIn("error", response, response)
        await self.until(
            lambda: ("succeeded",) in self.rows("SELECT state FROM runs ORDER BY rowid")
        )
        self.assertEqual(
            self.rows("SELECT state FROM runs ORDER BY rowid"),
            [("interrupted",), ("succeeded",)],
        )
        self.assertIsNone(self.control.poll())
        self.assertEqual(self.snapshot(), self.source_state)

    def containers(self) -> list[str]:
        found = []
        for journal in (self.state / "containers").glob("*/scope.json"):
            identity = json.loads(journal.read_text())["container_id"]
            if identity:
                found.append(identity)
        return found

    def docker(self, *arguments: str) -> bytes:
        socket = os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]
        return subprocess.run(
            ["docker", "--host", f"unix://{socket}", *arguments], capture_output=True, timeout=30
        ).stdout.strip()

    def running_containers(self, identity: str) -> bytes:
        return self.docker("container", "ls", "--quiet", "--filter", f"id={identity}")

    def remove_scopes(self) -> None:
        for identity in self.containers():
            self.docker("container", "rm", "--force", identity)
