"""Opt-in boundaries and evidence verification; these tests submit no model tasks."""

import copy
import io
import json
import subprocess
import sys
import unittest
from contextlib import redirect_stderr
from dataclasses import replace
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import test_mixed_acceptance as mixed_fixture

from ai_orchestrator.adapters.claude_interactive import CAPABILITIES
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.submission import RunSpec
from scripts.prepare_manual_acceptance import prepare
from scripts.prepare_mixed_acceptance import profile_toml
from scripts.run_manual_acceptance import ManualAcceptance, main
from scripts.run_mixed_acceptance import MixedAcceptance


class ManualAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        fixture = mixed_fixture.MixedAcceptanceTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.root, self.config, self.evidence = fixture.root, fixture.config, fixture.evidence
        configuration = load_config(self.config)
        claude = configuration.select_client("claude-linux")
        manual = replace(
            claude,
            id=uuid4(),
            name="claude-supervised",
            adapter_kind="claude-interactive",
            capabilities=CAPABILITIES,
        )
        self.config.write_text(self.config.read_text() + "\n" + profile_toml(manual))

    def test_preparation_pins_supervised_mode_and_checks_artifact_bytes_without_clients(
        self,
    ) -> None:
        with patch("subprocess.Popen", wraps=subprocess.Popen) as launch:
            prepare(self.config, self.evidence)
        self.assertTrue(all(call.args[0][0] == "git" for call in launch.call_args_list))
        for case in ("concurrent", "cancellation"):
            directory = self.evidence / case
            graph = RunSpec.load(directory / "graph.json")
            right = next(t for t in graph.tasks if t.key == "right")
            self.assertEqual(right.execution.client_profile, "claude-supervised")
            self.assertTrue(right.execution.requirements.live_input)
            self.assertEqual(right.execution.artifact_paths, ("right.txt",))
            (directory / "source/right.txt").write_bytes(b"23\n")
            check = subprocess.run(
                right.execution.checks[0].argv, cwd=directory / "source", capture_output=True
            )
            self.assertEqual(check.returncode, 0, check.stderr)
            (directory / "source/right.txt").write_bytes(b"wrong\n")
            self.assertNotEqual(
                subprocess.run(
                    right.execution.checks[0].argv, cwd=directory / "source", capture_output=True
                ).returncode,
                0,
            )

    def test_opt_in_is_required_before_any_state_access(self) -> None:
        with (
            patch.object(sys, "argv", ["manual", "--case-dir", str(self.evidence)]),
            redirect_stderr(io.StringIO()),
            patch("subprocess.Popen") as launch,
        ):
            with self.assertRaises(SystemExit):
                main()
            launch.assert_not_called()
        self.assertFalse(self.evidence.exists())
        for timeout in ("0", "43201"):
            with (
                patch.object(
                    sys,
                    "argv",
                    [
                        "manual",
                        "--case-dir",
                        str(self.evidence),
                        "--run-real-clients",
                        "--operator-timeout-seconds",
                        timeout,
                    ],
                ),
                redirect_stderr(io.StringIO()),
                patch("subprocess.Popen") as launch,
            ):
                with self.assertRaises(SystemExit):
                    main()
                launch.assert_not_called()

    def test_cancellation_needs_owned_wait_not_an_unwanted_input_delivery(self) -> None:
        prepare(self.config, self.evidence)
        acceptance = ManualAcceptance(self.evidence / "cancellation", verify_only=True)
        acceptance.report.update(
            wait_controls={"exclusive_claim": True},
            independent_progress=True,
            cancelled_with_input_owner=True,
        )
        final: dict[str, Any] = {"input_deliveries": [], "inspection_requests": []}
        with patch.object(MixedAcceptance, "verify_final"):
            acceptance.verify_final(final)
            changed = copy.deepcopy(final)
            changed["input_deliveries"] = [{"state": "acknowledged"}]
            with self.assertRaises(RuntimeError):
                acceptance.verify_final(changed)
            acceptance.report["cancelled_with_input_owner"] = False
            with self.assertRaises(RuntimeError):
                acceptance.verify_final(final)

    def test_offline_initialization_does_not_discover_clients_or_create_state(self) -> None:
        prepare(self.config, self.evidence)
        directory = self.evidence / "concurrent"
        (directory / "config.toml").unlink()
        with patch("subprocess.Popen", side_effect=AssertionError("offline launch")):
            acceptance = ManualAcceptance(directory, verify_only=True)
        self.assertEqual(acceptance.profiles, {})
        self.assertFalse((directory / "state").exists())

    def test_operator_decisions_reject_symlinks_public_files_and_oversize(self) -> None:
        path = self.root / "operator.json"
        path.write_text(json.dumps({"request": "exact-id", "action": "approve-once"}))
        path.chmod(0o600)
        self.assertEqual(ManualAcceptance.operator_decision(path)["action"], "approve-once")
        link = self.root / "link"
        link.symlink_to(path)
        with self.assertRaises(OSError):
            ManualAcceptance.operator_decision(link)
        path.chmod(0o644)
        with self.assertRaises(RuntimeError):
            ManualAcceptance.operator_decision(path)
        path.chmod(0o600)
        path.write_text("x" * 4097)
        with self.assertRaises(RuntimeError):
            ManualAcceptance.operator_decision(path)
