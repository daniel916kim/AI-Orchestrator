"""Supervised role preparation and exact operator gates; no model tasks."""

import copy
import json
import subprocess
import unittest
from unittest.mock import AsyncMock, MagicMock, patch

import test_manual_acceptance as manual_fixture

from ai_orchestrator.orchestration.planning import load_goal
from scripts.prepare_cli_acceptance import private_json
from scripts.prepare_planning_acceptance import CASES
from scripts.prepare_supervised_planning_acceptance import prepare
from scripts.run_supervised_planning_acceptance import SupervisedPlanningAcceptance


class SupervisedGoalTests(unittest.TestCase):
    def setUp(self) -> None:
        fixture = manual_fixture.ManualAcceptanceTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.config, self.root = fixture.config, fixture.root
        self.destination = self.root / "goals"

    def driver(self) -> SupervisedPlanningAcceptance:
        prepare(self.config, self.destination, "codex-linux", "claude-supervised")
        driver = SupervisedPlanningAcceptance(self.destination / "review")
        driver.run_id = "fixture-run"
        return driver

    def snapshot(self, stage: str = "write") -> dict[str, object]:
        return {
            "run": {"record": {"state": "running"}},
            "manual_controls": [
                {
                    "session_id": "session",
                    "cursor": 9,
                    "stage": stage,
                    "actions": ["approve-once", "deny"] if stage == "write" else ["exit"],
                }
            ],
            "inspection_requests": [
                {
                    "id": "request",
                    "session_id": "session",
                    "task_id": "task",
                    "status": "pending",
                    "evidence_cursor": 9,
                }
            ],
            "tasks": [
                {
                    "record": {
                        "id": "task",
                        "role": "planner",
                        "criteria": {"artifact_paths": ["proposal.json"]},
                    }
                }
            ],
        }

    def test_preparation_uses_supervised_roles_with_codex_worker_authority_and_no_launch(
        self,
    ) -> None:
        with patch("subprocess.Popen", wraps=subprocess.Popen) as launch:
            prepare(self.config, self.destination, "codex-linux", "claude-supervised")
        self.assertTrue(all(call.args[0][0] == "git" for call in launch.call_args_list))
        for case in CASES:
            directory = self.destination / case
            self.assertFalse((directory / "state").exists())
            if case == "graph":
                continue
            goal = load_goal(directory / "spec.json")
            self.assertEqual(goal.planner.profile, "claude-supervised")
            assert goal.synthesis is not None
            self.assertEqual(goal.synthesis.profile, "claude-supervised")
            self.assertEqual(goal.allowed_profiles, ("codex-linux", "claude-supervised"))
            self.assertTrue(goal.requirements.forced_cleanup)

    def test_current_approval_receipt_is_saved_and_consumed_before_input(self) -> None:
        driver = self.driver()
        private_json(
            driver.directory / "operator.json", {"request": "request", "action": "approve-once"}
        )

        def observe(request: object, control: object, action: str) -> None:
            if action == "approve-once":
                self.assertFalse((driver.directory / "operator.json").exists())
                self.assertTrue((driver.directory / "operator-decision-request.json").is_file())

        with (
            patch.object(driver, "inspect", return_value=self.snapshot()),
            patch.object(driver, "action", side_effect=observe) as action,
        ):
            driver.pump_operator()
        self.assertEqual(
            [call.args[-1] for call in action.call_args_list], ["wait", "approve-once"]
        )

    def test_absent_or_stale_decision_never_approves(self) -> None:
        driver = self.driver()
        with (
            patch.object(driver, "inspect", return_value=self.snapshot()),
            patch.object(driver, "action") as action,
            patch(
                "scripts.run_supervised_planning_acceptance.time.sleep",
                side_effect=InterruptedError,
            ),
        ):
            with self.assertRaises(InterruptedError):
                driver.pump_operator()
            self.assertEqual([call.args[-1] for call in action.call_args_list], ["wait"])
        # A new case preserves the first pending observation instead of overwriting it.
        other = SupervisedPlanningAcceptance(self.destination / "validated")
        other.run_id = "fixture-run"
        private_json(
            other.directory / "operator.json", {"request": "stale", "action": "approve-once"}
        )
        with (
            patch.object(other, "inspect", return_value=self.snapshot()),
            patch.object(other, "action") as action,
        ):
            with self.assertRaisesRegex(RuntimeError, "stale operator"):
                other.pump_operator()
            self.assertEqual([call.args[-1] for call in action.call_args_list], ["wait"])
        self.assertEqual(other.report["operator_decisions"], [])

    def test_unknown_view_never_guesses_input_or_pauses_active_time(self) -> None:
        driver = self.driver()
        with (
            patch.object(driver, "inspect", return_value=self.snapshot("unknown")),
            patch.object(driver, "action") as action,
        ):
            self.assertEqual(driver.pump_operator(), 0)
        action.assert_not_called()
        self.assertFalse((driver.directory / "awaiting-operator.json").exists())

    def test_redraw_confirms_the_new_wait_without_replaying_an_operator_action(self) -> None:
        driver = self.driver()
        old = self.snapshot()
        new = copy.deepcopy(old)
        new["inspection_requests"][0]["id"] = "replacement"  # type: ignore[index]
        new["manual_controls"][0]["cursor"] = 10  # type: ignore[index]
        with (
            patch.object(driver, "inspect", side_effect=[old, new]),
            patch.object(driver, "action") as action,
        ):
            driver.pump_operator()
        self.assertEqual([call.args[-1] for call in action.call_args_list], ["wait", "wait"])
        self.assertEqual(driver.waits, {"request", "replacement"})
        self.assertEqual(driver.report["operator_decisions"], [])
        self.assertFalse((driver.directory / "awaiting-operator.json").exists())
        with (
            patch.object(driver, "inspect", return_value=new),
            patch.object(driver, "action"),
            patch(
                "scripts.run_supervised_planning_acceptance.time.sleep",
                side_effect=InterruptedError,
            ),
        ):
            with self.assertRaises(InterruptedError):
                driver.pump_operator()
        current = json.loads((driver.directory / "awaiting-operator.json").read_text())
        self.assertEqual(current["request"], "replacement")

    def test_cancellation_observes_a_write_wait_without_approving_it(self) -> None:
        driver = self.driver()
        driver.case["case"] = "cancel-planner"
        with (
            patch.object(driver, "inspect", return_value=self.snapshot()),
            patch.object(driver, "action") as action,
        ):
            self.assertEqual(driver.pump_operator(), 0)
        self.assertEqual([call.args[-1] for call in action.call_args_list], ["wait"])
        self.assertFalse((driver.directory / "awaiting-operator.json").exists())

    def test_stale_control_is_reobserved_only_when_delivery_never_started(self) -> None:
        driver = self.driver()
        for delivered in (None, ("uncertain",)):
            with (
                patch.object(driver, "send_action", side_effect=RuntimeError("stale")) as send,
                patch("scripts.run_supervised_planning_acceptance.Database") as database,
            ):
                connection = database.return_value.__enter__.return_value.connection
                connection.execute.return_value.fetchone.side_effect = [
                    delivered,
                    ("resolved",),
                ]
                if delivered is None:
                    driver.action({"id": "request"}, {"actions": ["exit"]}, "exit")
                else:
                    with self.assertRaises(RuntimeError):
                        driver.action({"id": "request"}, {"actions": ["exit"]}, "exit")
                send.assert_called_once()

    def test_ipc_input_claims_exact_target_and_never_replays_rejection(self) -> None:
        driver = self.driver()
        request = {"id": "request", "evidence_cursor": 9}
        control = {"actions": ["approve-once"], "cursor": 9}
        for response in (
            {"result": {"accepted": True, "delivery": "uncertain"}},
            {"error": "stale"},
        ):
            client = MagicMock()
            client.request = AsyncMock(side_effect=[{"result": {}}, response, {"result": {}}])
            client.close = AsyncMock()
            with patch(
                "scripts.run_supervised_planning_acceptance.Client.connect",
                new=AsyncMock(return_value=client),
            ):
                if "error" in response:
                    with self.assertRaises(RuntimeError):
                        driver.send_action(request, control, "approve-once")
                else:
                    driver.send_action(request, control, "approve-once")
            self.assertEqual(
                [c.args[0] for c in client.request.call_args_list],
                ["inspection_claim", "manual_input", "inspection_release"],
            )
            self.assertEqual(client.request.call_args_list[1].args[1]["content"], "approve-once")
            client.close.assert_awaited_once()

    def test_run_finishing_between_polls_does_not_send_input_or_fail(self) -> None:
        driver = self.driver()
        snapshot = self.snapshot()
        snapshot["run"] = {"record": {"state": "succeeded"}}
        with (
            patch.object(driver, "inspect", return_value=snapshot),
            patch.object(driver, "action") as action,
        ):
            self.assertEqual(driver.pump_operator(), 0)
        action.assert_not_called()

    def test_completion_and_exit_remain_separate_named_operations(self) -> None:
        driver = self.driver()
        private_json(
            driver.directory / "operator.json",
            {"request": "request", "action": "confirm_completion"},
        )
        with (
            patch.object(driver, "inspect", return_value=self.snapshot("idle")),
            patch.object(driver, "action") as action,
        ):
            driver.pump_operator()
        self.assertEqual(
            [call.args[-1] for call in action.call_args_list],
            ["wait", "confirm_completion", "exit"],
        )
        self.assertEqual(driver.completed, {"session"})
        saved = json.loads((driver.directory / "operator-decision-request.json").read_text())
        self.assertEqual(saved["action"], "confirm_completion")
