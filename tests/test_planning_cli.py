"""Goal CLI/IPC review, role ownership, and portable offline evidence."""

import asyncio
import json
import sys
from typing import Any
from unittest.mock import patch
from uuid import uuid4

from test_supervisor import SupervisorFixture

from ai_orchestrator.orchestration.ipc import Client, send
from ai_orchestrator.orchestration.planning import load_submission


class PlanningCliTests(SupervisorFixture):
    async def cli(self, *arguments: str, content: bytes | None = None) -> tuple[int, str, str]:
        process = await asyncio.create_subprocess_exec(
            sys.executable,
            "-m",
            "ai_orchestrator",
            "--state-dir",
            str(self.state),
            *arguments,
            stdin=asyncio.subprocess.PIPE,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
            env=self.environment,
        )
        try:
            output, errors = await asyncio.wait_for(process.communicate(content), 15)
        finally:
            if process.returncode is None:
                process.kill()
                await process.wait()
        assert process.returncode is not None
        return process.returncode, output.decode(), errors.decode()

    def goal(self, *, synthesis: bool = False) -> dict[str, Any]:
        goal: dict[str, Any] = {
            "schema_version": 4,
            "goal": "Write a result\u001b[31m",
            "repository": str(self.source),
            "base_revision": "HEAD",
            "allowed_profiles": ["fixture"],
            "planner": {"profile": "fixture"},
            "requirements": {"forced_cleanup": False},
        }
        if synthesis:
            goal["synthesis"] = {"profile": "fixture"}
        return goal

    async def submit_goal(self, *, synthesis: bool = False) -> tuple[str, str]:
        identity = str(uuid4())
        path = self.root / "goal.json"
        path.write_text(json.dumps(self.goal(synthesis=synthesis)))
        code, output, errors = await self.cli(
            "run", "start", "--spec", str(path), "--request-id", identity
        )
        self.assertEqual(code, 0, errors)
        return output.strip(), identity

    async def review(self, run_id: str) -> dict[str, Any]:
        async with asyncio.timeout(15):
            while True:
                code, output, errors = await self.cli("run", "plan", run_id)
                self.assertEqual(code, 0, errors)
                result: dict[str, Any] = json.loads(output)
                if result["pending_review"]:
                    return result
                await asyncio.sleep(0.02)

    def target(self, review: dict[str, Any]) -> tuple[str, ...]:
        return (
            "--proposal-id",
            review["proposal_id"],
            "--revision",
            str(review["revision"]),
            "--digest",
            review["digest"],
        )

    async def settled(self, client: Client, run_id: str) -> dict[str, Any]:
        async with asyncio.timeout(20):
            while True:
                result = await self.inspect(client, {"run_id": run_id})
                run = result["run"]
                assert isinstance(run, dict)
                if run["record"]["state"] in {"succeeded", "failed", "cancelled"}:
                    status = (await client.request("status"))["result"]
                    assert isinstance(status, dict)
                    if not status["active"]:
                        return result
                await asyncio.sleep(0.02)

    async def test_detached_review_exact_decisions_synthesis_export_and_cleanup(self) -> None:
        client = await self.launch("planning")
        run_id, identity = await self.submit_goal(synthesis=True)
        review = await self.review(run_id)
        self.assertEqual(review["saved_proposal"]["tasks"][0]["key"], "planner")
        self.assertIn("\\u001b", json.dumps(review, ensure_ascii=True))
        status = (await client.request("status"))["result"]
        assert isinstance(status, dict)
        self.assertEqual(status["occupied_sessions"], 0)
        self.assertEqual(status["effective_capacity"], 2)
        # A lost start reply can be repeated without another planner or worker.
        code, output, errors = await self.cli(
            "run", "start", "--spec", str(self.root / "goal.json"), "--request-id", identity
        )
        self.assertEqual((code, output.strip()), (0, run_id), errors)
        target = self.target(review)
        bad = (*target[:-1], "0" * 64)
        self.assertEqual((await self.cli("run", "plan", run_id, "--accept", *bad))[0], 4)
        decisions = await asyncio.gather(
            *(self.cli("run", "plan", run_id, "--accept", *target) for _ in range(2))
        )
        self.assertEqual([d[0] for d in decisions], [0, 0], decisions)
        snapshot = await self.settled(client, run_id)
        self.assertEqual(snapshot["planning"]["synthesis_outcome"]["state"], "succeeded")
        self.assertEqual(snapshot["run"]["record"]["state"], "succeeded")
        self.assertEqual(
            {c["role"] for c in snapshot["clients"]}, {"planner", "worker", "synthesis"}
        )
        self.assertEqual(snapshot["run_syntheses"][0]["narrative_source"], "model_authored")
        self.assertEqual(snapshot["usage_summary"]["attempts"], 3)
        self.assertTrue(all(item["attempts"] == 1 for item in snapshot["role_usage"].values()))
        self.assertEqual((await self.cli("run", "plan", run_id, "--accept", *target))[0], 0)
        self.assertEqual((await self.cli("run", "plan", run_id, "--reject", *target))[0], 4)
        await self.shutdown()
        # Read-only commands work with no client discovery and preserve the database.
        before = (self.state / "state.sqlite3").read_bytes()
        with patch("shutil.which", side_effect=AssertionError("no discovery")):
            code, output, errors = await self.cli("run", "plan", run_id)
        self.assertEqual(code, 0, errors)
        self.assertEqual(json.loads(output)["decision"], "accepted")
        self.assertEqual(before, (self.state / "state.sqlite3").read_bytes())
        destination = self.root / "export"
        code, output, errors = await self.cli("run", "export", run_id, str(destination))
        self.assertEqual(code, 0, errors)
        manifest = json.loads(output)
        refs = [item["source_reference"] for item in manifest["files"]]
        self.assertTrue(any(ref and "/planning/" in ref for ref in refs))
        self.assertTrue(any(ref and "/synthesis/" in ref for ref in refs))
        self.assertEqual((await self.cli("run", "inspect-export", str(destination)))[0], 0)
        code, output, errors = await self.cli("cleanup", "preview", run_id)
        self.assertEqual(code, 0, errors)
        preview = json.loads(output)
        self.assertIsNone(preview["blocked"])
        self.assertEqual(
            (await self.cli("cleanup", "execute", run_id, "--resource", "proposal:" + run_id))[0], 4
        )
        self.assertTrue((self.state / review["artifact_path"]).is_file())

    async def test_old_protocol_rejection_and_reject_reconnect(self) -> None:
        client = await self.launch("planning")
        for version in (1, 2, 3):
            reply = await client.request("start", {"spec": self.goal()}, version=version)
            self.assertEqual(reply["error"], "unsupported_operation")
            reply = await client.request("plan", {"run_id": str(uuid4())}, version=version)
            self.assertEqual(reply["error"], "unsupported_operation")
        run_id, _ = await self.submit_goal()
        review = await self.review(run_id)
        target = self.target(review)
        for _ in range(2):
            self.assertEqual((await self.cli("run", "plan", run_id, "--reject", *target))[0], 0)
        snapshot = await self.settled(client, run_id)
        self.assertEqual(len(snapshot["attempts"]), 1)
        self.assertEqual(snapshot["graph"], [])
        self.assertEqual((await self.cli("run", "plan", run_id, "--accept", *target))[0], 4)

    async def test_lost_start_reply_and_saved_decision_after_owner_restart(self) -> None:
        await self.launch("planning")
        identity = str(uuid4())
        path = self.root / "goal.json"
        path.write_text(json.dumps(self.goal()))
        client = await self.connect()
        await send(
            client.writer,
            {
                "version": 4,
                "id": identity,
                "method": "start",
                "params": {"spec": load_submission(path).to_mapping()},
            },
        )
        await client.close()  # Drop the reply, preserving the original request identity.
        async with asyncio.timeout(10):
            while True:
                code, output, errors = await self.cli("run", "list")
                self.assertEqual(code, 0, errors)
                runs = json.loads(output)
                if runs:
                    run_id = runs[0]["record"]["id"]
                    break
                await asyncio.sleep(0.02)
        code, output, errors = await self.cli(
            "run", "start", "--spec", str(path), "--request-id", identity
        )
        self.assertEqual((code, output.strip()), (0, run_id), errors)
        review = await self.review(run_id)
        target = self.target(review)
        self.assertEqual((await self.cli("run", "plan", run_id, "--reject", *target))[0], 0)
        await self.shutdown()
        restarted = await self.launch("planning")
        self.assertEqual((await self.cli("run", "plan", run_id, "--reject", *target))[0], 0)
        snapshot = await self.inspect(restarted, {"run_id": run_id})
        attempts = snapshot["attempts"]
        assert isinstance(attempts, list)
        self.assertEqual(len(attempts), 1)
        self.assertEqual(snapshot["graph"], [])

    async def test_competing_review_decisions_have_one_durable_winner(self) -> None:
        client = await self.launch("planning")
        run_id, _ = await self.submit_goal()
        review = await self.review(run_id)
        target = self.target(review)
        replies = await asyncio.gather(
            self.cli("run", "plan", run_id, "--accept", *target),
            self.cli("run", "plan", run_id, "--reject", *target),
        )
        self.assertEqual(sorted(reply[0] for reply in replies), [0, 4])
        snapshot = await self.settled(client, run_id)
        saved = snapshot["planning"]["proposal"]
        self.assertEqual(saved["decision"], "accepted" if replies[0][0] == 0 else "rejected")
        if saved["decision"] == "rejected":
            self.assertEqual(len(snapshot["attempts"]), 1)
        self.assertEqual(
            (
                await self.cli(
                    "run",
                    "plan",
                    run_id,
                    "--accept" if saved["decision"] == "accepted" else "--reject",
                    *target,
                )
            )[0],
            0,
        )

    async def test_cancel_during_planner_input_wait_fences_worker_launch(self) -> None:
        client = await self.launch("planning-wait")
        run_id, _ = await self.submit_goal()
        await self.pending(client, {"run_id": run_id})
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        snapshot = await self.settled(client, run_id)
        self.assertEqual(snapshot["planning"]["phase"], "cancelled")
        self.assertEqual(snapshot["graph"], [])
        self.assertEqual(len(snapshot["attempts"]), 1)

    async def test_planner_exact_input_role_selector_and_review_cancellation(self) -> None:
        client = await self.launch("planning-wait")
        run_id, _ = await self.submit_goal()
        request = await self.pending(client, {"run_id": run_id})
        owner = request["owner"]
        assert isinstance(owner, dict)
        task_id = str(owner["task_id"])
        attachment = asyncio.create_task(
            self.cli(
                "run",
                "attach",
                run_id,
                "--task",
                task_id,
                "--request",
                str(request["id"]),
                "--input",
                content=b"private-role-answer\n",
            )
        )
        review = await self.review(run_id)
        self.assertEqual((await self.cli("run", "cancel", run_id))[0], 0)
        code, output, errors = await attachment
        self.assertEqual(code, 5, errors)
        self.assertNotIn("private-role-answer", output + errors)
        self.assertIn('"role": "planner"', output)
        self.assertEqual(
            (await self.cli("run", "plan", run_id, "--accept", *self.target(review)))[0], 4
        )
        snapshot = await self.settled(client, run_id)
        self.assertEqual(snapshot["planning"]["phase"], "cancelled")
        self.assertEqual(len(snapshot["attempts"]), 1)
