"""Private preparation, adversarial audits and opt-in scripted-engine rehearsal."""

import copy
import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

from test_release_acceptance import GUEST_PYTHON, configuration

from ai_orchestrator.orchestration.planning import load_goal
from ai_orchestrator.orchestration.submission import RunSpec
from scripts.prepare_planning_acceptance import CASES, prepare
from scripts.run_planning_acceptance import PlanningAcceptance, topology


class PreparationTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        engine = self.root / "docker"
        engine.write_text("#!/bin/sh\nexit 99\n")
        engine.chmod(0o700)
        self.template = self.root / "template.toml"
        configuration(self.template, str(engine), "sha256:" + "a" * 64, "/s", "scripted")

    def prepare(self) -> Path:
        destination = self.root / "e"
        with patch("scripts.prepare_planning_acceptance.validate_profile"):
            prepare(self.template, destination, "fixture")
        return destination

    def test_preparation_launches_only_git_and_preserves_explicit_authority(self) -> None:
        with patch("subprocess.Popen", wraps=subprocess.Popen) as process:
            destination = self.prepare()
        self.assertTrue(all(call.args[0][0] == "git" for call in process.call_args_list))
        for case in CASES:
            directory = destination / case
            self.assertEqual(directory.stat().st_mode & 0o077, 0)
            self.assertFalse((directory / "state").exists())
            self.assertFalse((directory / "proposal.json").exists())
            if case == "graph":
                self.assertEqual(RunSpec.load(directory / "spec.json").schema_version, 2)
                continue
            goal = load_goal(directory / "spec.json")
            self.assertTrue(goal.requirements.forced_cleanup)
            self.assertEqual(goal.planning_limits.max_tasks, 3)
            self.assertEqual(goal.planning_limits.max_edges, 2)
            self.assertEqual(goal.limits.max_sessions, 2)
            self.assertEqual(
                goal.acceptance_mode.value, "validated" if case == "validated" else "review"
            )
            self.assertIsNotNone(goal.synthesis)
        partial = load_goal(destination / "partial" / "spec.json")
        self.assertEqual(partial.required_checks, ("reject-right-output",))

    def test_attempt_marker_prevents_retry_even_without_result_or_state(self) -> None:
        directory = self.prepare() / "review"
        (directory / "started.json").write_text("{}")
        with self.assertRaisesRegex(RuntimeError, "already attempted"):
            PlanningAcceptance(directory)

    def test_offline_audit_preserves_failed_evidence_and_launches_nothing(self) -> None:
        directory = self.prepare() / "review"
        original = b'{"status":"failed"}'
        (directory / "result.json").write_bytes(original)
        auditor = PlanningAcceptance(directory, verify_only=True)
        with patch(
            "subprocess.Popen", side_effect=AssertionError("offline audit launches nothing")
        ):
            with self.assertRaisesRegex(RuntimeError, "did not pass"):
                auditor.verify_saved()
        self.assertEqual((directory / "result.json").read_bytes(), original)
        self.assertFalse(list(directory.glob("audit-*.json")))

    def test_scripted_pass_cannot_certify_real_client_acceptance(self) -> None:
        directory = self.prepare() / "review"
        result = {
            "status": "passed",
            "evidence_kind": "scripted_engine_fixture",
            "real_acceptance_run": False,
        }
        (directory / "result.json").write_text(json.dumps(result))
        driver = PlanningAcceptance(directory, verify_only=True)
        with self.assertRaisesRegex(RuntimeError, "cannot establish real acceptance"):
            driver.verify_saved()
        self.assertFalse(list(directory.glob("audit-*.json")))

    def test_cleanup_commands_do_not_depend_on_evidence_writes(self) -> None:
        driver = PlanningAcceptance(self.prepare() / "review")
        driver.tearing_down = True
        completed = subprocess.CompletedProcess([], 0, b"{}", b"")
        with (
            patch("subprocess.run", return_value=completed),
            patch("pathlib.Path.write_bytes", side_effect=OSError("disk full")),
            patch("scripts.run_planning_acceptance.private_json", side_effect=OSError("disk full")),
        ):
            self.assertEqual(driver.cli("supervisor", "stop"), (0, "{}"))
            self.assertEqual(driver.engine("rm", "--force", "owned-control"), b"{}")

    def test_cancel_failure_still_stops_supervisor_and_reaps_control(self) -> None:
        driver = PlanningAcceptance(self.prepare() / "review")

        def fail() -> None:
            driver.run_id = "fixture-run"
            raise OSError("evidence storage full")

        control = MagicMock()
        control.poll.return_value = None
        with (
            patch("subprocess.Popen", return_value=control),
            patch.object(driver, "engine", return_value=b""),
            patch.object(driver, "workflow", side_effect=fail),
            patch.object(driver, "cli", side_effect=RuntimeError("cancel reply lost")),
            patch.object(driver, "stop") as stop,
            patch.object(driver, "source_unchanged") as preserve,
        ):
            self.assertEqual(driver.run(), 1)
        stop.assert_called_once()
        preserve.assert_called_once()
        control.terminate.assert_called_once()
        control.wait.assert_called_once()

    def test_preparation_refuses_existing_or_repository_evidence_directory(self) -> None:
        self.prepare()
        with patch("scripts.prepare_planning_acceptance.validate_profile"):
            with self.assertRaises(ValueError):
                prepare(self.template, self.root / "e", "fixture")
            repo = self.root / "repo"
            repo.mkdir()
            subprocess.run(["git", "init", "-q", str(repo)], check=True)
            with self.assertRaisesRegex(ValueError, "outside Git"):
                prepare(self.template, repo / "private", "fixture")


class TopologyTests(unittest.TestCase):
    def proposal(self) -> dict[str, object]:
        return {
            "tasks": [
                {"key": "chosen-one", "artifact_paths": ["right.txt"]},
                {"key": "another-name", "artifact_paths": ["left.txt"]},
                {
                    "key": "consumer-name",
                    "artifact_paths": ["summary.txt"],
                    "dependencies": ["chosen-one", "another-name"],
                    "artifact_inputs": [
                        {"dependency": "chosen-one", "artifact": "right.txt"},
                        {"dependency": "another-name", "artifact": "left.txt"},
                    ],
                },
            ]
        }

    def test_output_semantics_allow_arbitrary_model_keys_and_order(self) -> None:
        self.assertEqual(
            topology(self.proposal()), (["another-name", "chosen-one"], "consumer-name")
        )

    def test_superficially_successful_but_wrong_graph_fails(self) -> None:
        proposal = self.proposal()
        tasks = proposal["tasks"]
        assert isinstance(tasks, list)
        variants = []
        changed = copy.deepcopy(tasks)
        changed[0]["dependencies"] = ["another-name"]
        variants.append(changed)
        changed = copy.deepcopy(tasks)
        changed[-1]["artifact_inputs"][0]["dependency"] = "another-name"
        variants.append(changed)
        changed = copy.deepcopy(tasks)
        changed[0]["artifact_paths"] = ["unexpected.txt"]
        variants.append(changed)
        variants.append(tasks[:-1])
        for tasks in variants:
            with self.subTest(tasks=tasks), self.assertRaises(RuntimeError):
                topology({"tasks": tasks})


class Rehearsal(PlanningAcceptance):
    evidence_kind = "scripted_engine_fixture"

    def service_command(self, phase: str) -> list[str]:
        return [
            sys.executable,
            "-m",
            "fixtures.supervisor_service",
            str(self.state),
            "container-planning",
            str(self.config),
        ]


@unittest.skipUnless(
    os.environ.get("AI_ORCHESTRATOR_CONTAINER_IMAGE"), "opt-in local container image required"
)
class RehearsalTests(unittest.TestCase):
    def test_every_case_runs_and_audits_through_production_lifecycle(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary).resolve()
            engine = shutil.which("docker")
            assert engine is not None
            image = os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"]
            socket = os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]
            version = (
                subprocess.run(
                    [
                        engine,
                        "--host",
                        f"unix://{socket}",
                        "run",
                        "--pull=never",
                        "--rm",
                        "--network",
                        "none",
                        "--entrypoint",
                        GUEST_PYTHON,
                        image,
                        "--version",
                    ],
                    capture_output=True,
                    check=True,
                    timeout=30,
                )
                .stdout.decode()
                .strip()
            )
            configuration(root / "template.toml", engine, image, socket, version)
            with patch("scripts.prepare_planning_acceptance.validate_profile"):
                prepare(root / "template.toml", root / "e", "fixture")
            tests = Path(__file__).parent
            search = os.pathsep.join((str(tests), str(tests.parent / "src")))
            with patch.dict(os.environ, {"PYTHONPATH": search}):
                for case in CASES:
                    with self.subTest(case=case):
                        directory = root / "e" / case
                        self.assertEqual(
                            Rehearsal(directory).run(), 0, (directory / "result.json").read_text()
                        )
                        self.assertEqual(Rehearsal(directory, verify_only=True).verify_saved(), 0)
                        self.assertFalse(
                            json.loads((directory / "result.json").read_text())[
                                "real_acceptance_run"
                            ]
                        )


if __name__ == "__main__":
    unittest.main()
