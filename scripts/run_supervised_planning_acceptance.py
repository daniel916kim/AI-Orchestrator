"""Supervised goal acceptance with exact, explicit operator-file decisions."""

import argparse
import asyncio
import os
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from ai_orchestrator.orchestration.ipc import Client
from ai_orchestrator.storage.database import Database
from scripts.prepare_cli_acceptance import private_json
from scripts.run_manual_acceptance import ManualControls
from scripts.run_planning_acceptance import PlanningAcceptance
from scripts.run_release_acceptance import read, require


class SupervisedPlanningAcceptance(ManualControls, PlanningAcceptance):
    """Reuse the planning workflow and established named-input/claim controls."""

    def __init__(
        self, directory: Path, *, verify_only: bool = False, operator_timeout_seconds: int = 7200
    ) -> None:
        super().__init__(directory, verify_only=verify_only)
        require(self.case.get("role_adapter") == "claude-interactive", "not a supervised goal case")
        require(60 <= operator_timeout_seconds <= 43200, "invalid operator timeout")
        self.operator_timeout = operator_timeout_seconds
        self.operator_deadline = time.monotonic() + operator_timeout_seconds
        self.handled: set[str] = set()
        self.waits: set[str] = set()
        self.completed: set[str] = set()
        self.report["operator_timeout_seconds"] = operator_timeout_seconds
        self.report["operator_decisions"] = []

    def send_action(self, request: Any, control: Any, action: str) -> None:
        async def send() -> None:
            client = await Client.connect(self.state)
            params = {"run_id": self.run_id, "request_id": request["id"]}
            claimed = False
            try:
                reply = await client.request("inspection_claim", params, version=2)
                require("error" not in reply, "inspection claim rejected")
                claimed = True
                command = {**params, "cursor": max(control["cursor"], request["evidence_cursor"])}
                if action in control["actions"]:
                    method = "manual_input"
                    command["content"] = action
                elif action == "confirm_completion":
                    method = "confirm_completion"
                else:
                    method = "inspection_action"
                    command["action"] = action
                reply = await client.request(method, command, version=2)
                result = reply.get("result")
                require(
                    "error" not in reply
                    and isinstance(result, dict)
                    and result.get("accepted") is True,
                    "inspection action rejected",
                )
                assert isinstance(result, dict)
                if method == "manual_input":
                    require(
                        result.get("delivery") == "uncertain", "invalid input delivery semantics"
                    )
            finally:
                if claimed:
                    try:
                        await client.request("inspection_release", params, version=2)
                    except (OSError, ValueError, TimeoutError, asyncio.IncompleteReadError):
                        pass  # Release failure cannot authorize another input attempt.
                await client.close()

        asyncio.run(send())

    def action(self, request: Any, control: Any, action: str) -> None:
        try:
            self.send_action(request, control, action)
        except RuntimeError:
            # A redraw can replace the request before the CLI claims it. Only
            # confirmed non-delivery permits observing a fresh target; never replay.
            with Database(self.state, read_only=True) as db:
                delivered = db.connection.execute(
                    "SELECT 1 FROM input_deliveries WHERE request_id=?", (request["id"],)
                ).fetchone()
                saved = db.connection.execute(
                    "SELECT status FROM inspection_requests WHERE id=?", (request["id"],)
                ).fetchone()
            if (
                action in control["actions"]
                and delivered is None
                and saved
                and saved[0] != "pending"
            ):
                self.handled.add(request["id"])
                return
            raise

    def until(self, predicate: Callable[[], Any], seconds: float) -> Any:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            # Confirmed client waits pause role active time, and operator time has
            # its own bound. Scheduler and cleanup timeouts remain independent.
            deadline += self.pump_operator()
            time.sleep(0.2)
        raise TimeoutError("supervised acceptance handshake deadline expired")

    def confirm_wait(self, pending: tuple[dict[str, Any], dict[str, Any]] | None) -> None:
        if pending is None:
            return
        request, view = pending
        if view["stage"] in {"trust", "write", "idle"} and request["id"] not in self.waits:
            self.action(request, view, "wait")
            self.waits.add(request["id"])

    def same_view(self, request: dict[str, Any], view: dict[str, Any]) -> bool:
        snapshot = self.inspect(self.run_id)
        require(
            snapshot["run"]["record"]["state"]
            not in {"succeeded", "failed", "cancelled", "interrupted"},
            "run settled while awaiting operator decision",
        )
        pending = self.pending(snapshot)
        current = bool(
            pending is not None
            and pending[0]["id"] == request["id"]
            and pending[1]["cursor"] == view["cursor"]
        )
        if not current:
            self.confirm_wait(pending)
        return current

    def finished(self, run: str, seconds: float = 600) -> str:
        state = super().finished(run, seconds)
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            if not self.json("supervisor", "status")["active"]:
                return state
            time.sleep(0.2)
        raise TimeoutError("supervised cleanup did not settle")

    def pump_operator(self) -> float:
        if not self.run_id or self.tearing_down:
            return 0
        snapshot = self.inspect(self.run_id)
        if snapshot["run"]["record"]["state"] in {
            "succeeded",
            "failed",
            "cancelled",
            "interrupted",
        }:
            return 0  # The polling predicate observes settlement on its next pass.
        pending = self.pending(snapshot)
        if pending is None:
            return 0
        request, view = pending
        identity = request["id"]
        stage = view["stage"]
        if identity in self.handled:
            return 0
        self.confirm_wait(pending)
        if stage in {"theme", "notes"}:
            self.handled.add(identity)
            self.action(request, view, view["actions"][0])
            return 0
        if stage == "exit-confirm":
            require(
                request["session_id"] in self.completed, "exit lacks operator completion intent"
            )
            self.handled.add(identity)
            self.action(request, view, "exit")
            return 0
        if stage not in {"trust", "write", "idle"}:
            # Startup and active model output are not input authorization.
            # Keep observing under the ordinary active/deadline limits.
            return 0
        began = time.monotonic()
        if stage == "write" and (
            self.case["case"] == "cancel-planner"
            or (
                self.case["case"] == "cancel-synthesis"
                and any(
                    t["record"]["id"] == request["task_id"] and t["record"]["role"] == "synthesis"
                    for t in snapshot["tasks"]
                )
            )
        ):
            return 0  # Observe a live pending write, then cancel without granting it.
        if stage == "idle":
            time.sleep(2)  # Settle redraws before asking; inactivity never confirms completion.
            if not self.same_view(request, view):
                return time.monotonic() - began
        task = next(
            t["record"] for t in snapshot["tasks"] if t["record"]["id"] == request["task_id"]
        )
        require(task["role"] in {"planner", "synthesis"}, "unexpected interactive worker")
        message = {
            "request": identity,
            "stage": stage,
            "session": request["session_id"],
            "role": task["role"],
            "cursor": view["cursor"],
            "actions": view["actions"],
            "artifacts": task["criteria"]["artifact_paths"],
            "screen_fingerprint": view["screen_fingerprint"]
            if "screen_fingerprint" in view
            else view.get("fingerprint"),
        }
        prompt = self.directory / f"operator-request-{identity}.json"
        private_json(prompt, message)
        target = self.directory / "awaiting-operator.json"
        if target.exists():
            target.unlink()
        private_json(target, message)
        decision_path = self.directory / "operator.json"
        while time.monotonic() < self.operator_deadline:
            if not self.same_view(request, view):
                target.unlink(missing_ok=True)
                return time.monotonic() - began
            if not decision_path.exists():
                time.sleep(0.2)
                continue
            decision = self.operator_decision(decision_path)
            decision_path.unlink()  # Consume before delivery; uncertainty never replays.
            require(decision["request"] == identity, "stale operator decision")
            fresh = self.pending(self.inspect(self.run_id))
            require(
                fresh is not None
                and fresh[0]["id"] == identity
                and fresh[1]["cursor"] == view["cursor"],
                "operator view changed",
            )
            action = decision["action"]
            require(
                action in view["actions"] or (stage == "idle" and action == "confirm_completion"),
                "unsupported operator decision",
            )
            self.handled.add(identity)
            self.report["operator_decisions"].append({**message, "action": action})
            private_json(self.directory / f"operator-decision-{identity}.json", decision)
            target.unlink()
            self.action(request, view, action)
            if action == "confirm_completion":
                self.completed.add(request["session_id"])
                self.action(request, view, "exit")
            return time.monotonic() - began
        raise TimeoutError("operator decision deadline expired")

    def verify_saved(self) -> int:
        original = read(self.directory / "result.json")
        require(
            self.case["case"] in {"cancel-planner", "graph"} or original["operator_decisions"],
            "missing operator evidence",
        )
        for item in original["operator_decisions"]:
            require(
                read(self.directory / f"operator-decision-{item['request']}.json")
                == {"request": item["request"], "action": item["action"]},
                "operator receipt changed",
            )
        return super().verify_saved()


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-dir", type=Path, required=True)
    parser.add_argument("--operator-timeout-seconds", type=int, default=7200)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--run-real-clients", action="store_true")
    mode.add_argument("--verify-only", action="store_true")
    args = parser.parse_args(argv)
    os.umask(0o077)
    acceptance = SupervisedPlanningAcceptance(
        args.case_dir.resolve(strict=True),
        verify_only=args.verify_only,
        operator_timeout_seconds=args.operator_timeout_seconds,
    )
    return acceptance.verify_saved() if args.verify_only else acceptance.run()


if __name__ == "__main__":
    raise SystemExit(main())
