"""Rehearse the release driver with a scripted client; never real-client acceptance."""

import json
import os
import shutil
import subprocess
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.submission import RunSpec
from scripts.prepare_release_acceptance import CASES, CODEX_LIMIT_BRIEF, prepare
from scripts.run_release_acceptance import ReleaseAcceptance

GUEST_PYTHON = "/usr/local/bin/python3"


class Rehearsal(ReleaseAcceptance):
    def service_command(self, phase: str) -> list[str]:
        complete = self.case["case"] == "maintenance" or (
            self.case["case"] == "crash" and phase == "restarted"
        )
        scenario = "container-complete" if complete else "container-hang"
        fixture = [sys.executable, "-m", "fixtures.supervisor_service"]
        return [*fixture, str(self.state), scenario, str(self.config)]


def configuration(path: Path, engine: str, image: str, socket: str, version: str) -> None:
    path.write_text(
        "[[clients]]\n"
        'id = "06bed58d-073e-4ba7-b314-82303bad9c67"\nname = "fixture"\n'
        f"executable = {json.dumps(engine)}\ntested_versions = [{json.dumps(version)}]\n"
        "sandbox = 'workspace-write'\n"
        "[clients.capabilities]\ncompletion = 'supported'\nforced_cleanup = 'supported'\n"
        f"[clients.container]\nimage = {json.dumps(image)}\nsocket = {json.dumps(socket)}\n"
        f"client_executable = {json.dumps(GUEST_PYTHON)}\n"
    )


class PreparationTests(unittest.TestCase):
    def test_cases_are_private_bounded_and_launch_nothing(self) -> None:
        with tempfile.TemporaryDirectory(dir="/tmp") as temporary:
            root = Path(temporary).resolve()
            engine = root / "docker"
            engine.write_text("#!/bin/sh\nexit 99\n")
            engine.chmod(0o700)
            template = root / "template.toml"
            configuration(template, str(engine), "sha256:" + "a" * 64, "/s", "scripted")
            with (
                patch("scripts.prepare_release_acceptance.validate_profile"),
                patch("subprocess.Popen", wraps=subprocess.Popen) as process,
            ):
                prepare(template, root / "evidence", "fixture")
            self.assertTrue(all(call.args[0][0] == "git" for call in process.call_args_list))
            for case in CASES:
                directory = root / "evidence" / case
                spec = RunSpec.load(directory / "graph.json")
                self.assertTrue(spec.requirements.forced_cleanup)
                self.assertEqual(directory.stat().st_mode & 0o077, 0)
                self.assertEqual(
                    load_config(directory / "config.toml").state_dir, directory / "state"
                )
            limit = RunSpec.load(root / "evidence" / "limit" / "graph.json")
            self.assertEqual(limit.tasks[0].execution.brief, CODEX_LIMIT_BRIEF)


@unittest.skipUnless(
    os.environ.get("AI_ORCHESTRATOR_CONTAINER_IMAGE"), "opt-in local container image required"
)
class RehearsalTests(unittest.TestCase):
    def test_every_case_passes_and_audits_with_a_scripted_client(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name).resolve()
        engine = shutil.which("docker")
        assert engine is not None
        image = os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"]
        socket = os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]
        version = subprocess.run(
            [engine, "--host", f"unix://{socket}", "run", "--rm", "--network", "none"]
            + ["--entrypoint", GUEST_PYTHON, image, "--version"],
            capture_output=True,
            check=True,
            timeout=30,
        ).stdout.decode()
        configuration(root / "template.toml", engine, image, socket, version.strip())
        with patch("scripts.prepare_release_acceptance.validate_profile"):
            prepare(root / "template.toml", root / "e", "fixture")
        tests = Path(__file__).parent
        search = os.pathsep.join((str(tests), str(tests.parent / "src")))
        with patch.dict(os.environ, {"PYTHONPATH": search}):
            for case in CASES:
                with self.subTest(case=case):
                    directory = root / "e" / case
                    self.assertEqual(Rehearsal(directory).run(), 0)
                    self.assertEqual(Rehearsal(directory, verify_only=True).verify_saved(), 0)
