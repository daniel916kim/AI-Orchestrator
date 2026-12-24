"""Offline acceptance fixtures and evidence guards; never invoke model tasks."""

import io
import json
import os
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from unittest.mock import patch

from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.submission import RunSpec
from ai_orchestrator.orchestration.workspaces import git
from scripts.prepare_graph_acceptance import CASES, PROBE, prepare, source_snapshot
from scripts.run_graph_acceptance import Acceptance, main, replay_ids


class GraphAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.executable = self.root / "docker"
        self.executable.write_text(f"#!/bin/sh\ntouch {self.root / 'unexpected-launch'}\nexit 99\n")
        self.executable.chmod(0o700)
        self.config = self.root / "template.toml"
        template = (
            Path(__file__).resolve().parents[1] / "examples/orchestrator-container.toml"
        ).read_text()
        self.config.write_text(template.replace('"docker" # Host', f'"{self.executable}" # Host'))
        self.evidence = self.root / "e"

    def test_preparation_keeps_real_gates_and_produces_checked_graphs_without_launch(self) -> None:
        report = prepare(self.config, self.evidence)
        self.assertFalse(report["phase3_complete"])
        self.assertFalse(report["real_acceptance_run"])
        self.assertEqual(report["cases"], dict.fromkeys(CASES, "not_run"))
        for case in CASES:
            directory = self.evidence / case
            spec = RunSpec.load(directory / "graph.json")
            self.assertEqual(spec.max_sessions, 2)
            self.assertTrue(spec.requirements.forced_cleanup)
            self.assertTrue(spec.combined_checks)
            self.assertEqual(len(spec.tasks), 3 if case == "concurrent" else 2)
            self.assertTrue(all(task.execution.checks for task in spec.tasks))
            self.assertEqual(
                source_snapshot(directory / "source"),
                json.loads((directory / "source-before.json").read_text()),
            )
            profile = load_config(directory / "config.toml").select_client(
                "codex-linux", needs_write=True
            )
            assert profile.container is not None
            self.assertEqual(profile.container.image, report["image"])
            self.assertFalse((directory / "state").exists())
            self.assertEqual(os.stat(directory).st_mode & 0o777, 0o700)
            self.assertEqual(os.stat(directory / "graph.json").st_mode & 0o777, 0o600)
            self.assertEqual(
                git(directory / "source", "show", f"{spec.base_revision}:operator.txt"),
                b"committed\n",
            )
            self.assertEqual(
                bool(git(directory / "source", "status", "--porcelain")), case != "conflict"
            )
        self.assertFalse((self.root / "unexpected-launch").exists())
        concurrent = RunSpec.load(self.evidence / "concurrent/graph.json")
        self.assertEqual(concurrent.tasks[-1].dependencies, ("left", "right"))
        self.assertEqual(len(concurrent.tasks[-1].artifact_inputs), 2)
        repository = self.evidence / "concurrent/source"
        for task in concurrent.tasks:
            for rule in task.execution.artifact_rules:
                assert rule.expected_text is not None
                (repository / rule.path).write_text(rule.expected_text)
        combined = concurrent.combined_checks[0]
        self.assertEqual(
            subprocess.run(combined.argv, cwd=repository, capture_output=True).returncode, 0
        )
        (repository / "summary.txt").write_text("incorrect\n")
        self.assertNotEqual(
            subprocess.run(combined.argv, cwd=repository, capture_output=True).returncode, 0
        )

    def test_rejects_unregistered_image_before_allocation(self) -> None:
        self.config.write_text(self.config.read_text().replace("sha256:7f96", "sha256:0000"))
        with self.assertRaises(ValueError):
            prepare(self.config, self.evidence)
        self.assertFalse(self.evidence.exists())

    def test_rejects_existing_evidence_and_git_worktree(self) -> None:
        self.evidence.mkdir()
        with self.assertRaises(ValueError):
            prepare(self.config, self.evidence)
        git(self.root, "init", "-q")
        with self.assertRaises(ValueError):
            prepare(self.config, self.root / "private")
        self.assertFalse((self.root / "private").exists())

    def test_source_snapshot_detects_index_working_and_untracked_changes(self) -> None:
        prepare(self.config, self.evidence)
        repository = self.evidence / "concurrent/source"
        before = source_snapshot(repository)
        (repository / "untracked.txt").write_text("changed\n")
        self.assertNotEqual(source_snapshot(repository), before)
        (repository / "untracked.txt").write_text("operator untracked\n")
        self.assertEqual(source_snapshot(repository), before)
        git(repository, "add", "operator.txt")
        self.assertNotEqual(source_snapshot(repository), before)

    def test_probe_is_bounded_and_records_escaped_tool_identity(self) -> None:
        probe = self.root / "probe.py"
        probe.write_text(PROBE)
        result = subprocess.run(
            [sys.executable, str(probe), "left", "token", ".2"],
            cwd=self.root,
            capture_output=True,
            timeout=5,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        marker = json.loads((self.root / "left-tool.json").read_text())
        self.assertEqual(marker["token"], "token")
        self.assertEqual(marker["pgid"], marker["sid"])
        self.assertNotEqual(marker["pgid"], marker["parent_pgid"])
        self.assertTrue((self.root / "left-heartbeat.txt").read_text().splitlines())

    def test_real_execution_requires_explicit_opt_in(self) -> None:
        with redirect_stderr(io.StringIO()), patch("subprocess.Popen") as launch:
            with self.assertRaises(SystemExit) as error:
                main(["--case-dir", str(self.evidence)])
        self.assertEqual(error.exception.code, 2)
        launch.assert_not_called()
        self.assertFalse(self.evidence.exists())

    def test_source_observation_failure_still_requests_supervisor_cleanup(self) -> None:
        prepare(self.config, self.evidence)
        acceptance = Acceptance(self.evidence / "concurrent")
        commands: list[tuple[str, ...]] = []

        def cli(*args: str, retain: str | None = None) -> object:
            commands.append(args)
            if args[:2] == ("run", "start"):
                raise RuntimeError("ambiguous start reply")
            return {}

        with (
            patch.object(acceptance, "cli", side_effect=cli),
            patch("scripts.run_graph_acceptance.subprocess.Popen") as launch,
            patch(
                "scripts.run_graph_acceptance.source_snapshot", side_effect=OSError("unreadable")
            ),
            patch("sys.stdout", new_callable=io.StringIO),
        ):
            self.assertEqual(acceptance.run(), 1)
        self.assertIn(("supervisor", "stop"), commands)
        launch.return_value.terminate.assert_called_once()
        result = json.loads((self.evidence / "concurrent/result.json").read_text())
        self.assertEqual(result["status"], "failed")
        self.assertTrue(result["supervisor_stopped"])
        self.assertIn("unreadable", result["teardown_errors"])

    def test_no_reuse_of_attempted_cases_or_unordered_replay(self) -> None:
        prepare(self.config, self.evidence)
        directory = self.evidence / "concurrent"
        (directory / "state").mkdir()
        with self.assertRaisesRegex(RuntimeError, "fresh state"):
            Acceptance(directory)
        replay = self.root / "replay"
        replay.write_text('{"version": 1, "id": 2}\n{"version": 1, "id": 3}\n')
        self.assertEqual(replay_ids(replay), [2, 3])
        for content in (
            '{"version": 1, "id": 3}\n{"version": 1, "id": 2}\n',
            '{"version": 1, "id": 2}\n{"version": 1, "id": 2}\n',
            "",
        ):
            replay.write_text(content)
            with self.assertRaises(RuntimeError):
                replay_ids(replay)

    def test_replay_distinguishes_client_json_fragments_from_event_cursors(self) -> None:
        replay = self.root / "replay"
        replay.write_text(
            '{"type":"assistant","content":"partial\n'
            '{"id": 999}\n'
            '{"version": 1, "id": 2}\n'
            "remaining client bytes\n"
            '{"version": 1, "id": 3}\n'
        )
        self.assertEqual(replay_ids(replay), [2, 3])
        replay.write_text('{"version": 1, "id": broken\n')
        with self.assertRaises(json.JSONDecodeError):
            replay_ids(replay)
