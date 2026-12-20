"""Acceptance preparation and negative CLI gate checks; no real AI clients."""

import io
import json
import os
import socket
import sys
import tempfile
import unittest
from contextlib import redirect_stdout
from pathlib import Path

from ai_orchestrator.adapters.codex_profile import TESTED_VERSION
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.submission import TaskSpec
from ai_orchestrator.orchestration.workspaces import git
from scripts.prepare_cli_acceptance import (
    CHECK_CODE,
    EXPECTED_RESULT,
    FIXED_SOURCE,
    audit_cli_gate,
    main,
    prepare,
    source_snapshot,
)


class AcceptancePreparationTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.executable = self.root / "client"
        self.marker = self.root / "unexpected-task"
        self.executable.write_text(
            f"#!{sys.executable}\nimport sys\nfrom pathlib import Path\n"
            f"if sys.argv[1:] == ['--version']: print({TESTED_VERSION!r})\n"
            f"else: Path({str(self.marker)!r}).write_text('unexpected exec'); sys.exit(1)\n"
        )
        self.executable.chmod(0o700)
        self.evidence = self.root / "e"

    def test_preparation_preserves_real_gates_and_generates_deterministic_spec(self) -> None:
        report = prepare(self.executable, self.evidence)
        self.assertEqual(report["status"], "blocked")
        self.assertFalse(report["phase2_complete"])
        self.assertFalse(report["real_acceptance_run"])
        blockers = report["blockers"]
        assert isinstance(blockers, list)
        self.assertIn("out_of_group_forced_cleanup_unverified", blockers)
        for filename in ("coding-task.json", "cancellation-task.json"):
            self.assertTrue(TaskSpec.load(self.evidence / filename).requirements.forced_cleanup)
        profile = load_config(self.evidence / "config.toml").select_client("codex")
        self.assertEqual(profile.capabilities.forced_cleanup.value, "unknown")
        before = json.loads((self.evidence / "source-before.json").read_text())
        self.assertEqual(source_snapshot(self.evidence / "source"), before)
        self.assertTrue(before["staged_diff"])
        self.assertTrue(before["working_diff"])
        self.assertFalse((self.evidence / "state").exists())
        self.assertFalse(self.marker.exists())
        self.assertEqual(self.evidence.stat().st_mode & 0o777, 0o700)
        self.assertEqual((self.evidence / "config.toml").stat().st_mode & 0o777, 0o600)
        namespace: dict[str, object] = {}
        workspace = self.root / "work"
        workspace.mkdir()
        (workspace / "calculator.py").write_text(FIXED_SOURCE)
        (workspace / "result.txt").write_text(EXPECTED_RESULT)
        previous = Path.cwd()
        try:
            os.chdir(workspace)
            exec(CHECK_CODE, namespace)
            (workspace / "calculator.py").write_text("def add(a, b): return a - b\n")
            with self.assertRaises(AssertionError):
                exec(CHECK_CODE, {})
        finally:
            os.chdir(previous)

    def test_private_output_must_be_fresh_and_outside_source_checkout(self) -> None:
        repository = self.root / "repo"
        repository.mkdir()
        git(repository, "init", "-q")
        with self.assertRaises(ValueError):
            prepare(self.executable, repository / "evidence")
        self.assertFalse((repository / "evidence").exists())
        self.evidence.mkdir()
        with self.assertRaises(ValueError):
            prepare(self.executable, self.evidence)
        self.assertFalse(self.marker.exists())

    def test_summary_distinguishes_preparation_from_real_acceptance(self) -> None:
        with redirect_stdout(io.StringIO()):
            code = main(["--executable", str(self.executable), "--output-dir", str(self.evidence)])
        self.assertEqual(code, 2)
        report = json.loads((self.evidence / "result.json").read_text())
        self.assertFalse(report["phase2_complete"])
        self.assertTrue(report["source_preserved"])
        self.assertEqual(set(report["cases"].values()), {"not_run"})

    def test_production_cli_gate_rejects_before_any_task_or_workspace(self) -> None:
        probe = socket.socket(socket.AF_UNIX)
        try:
            probe.bind(str(self.root / "probe.sock"))
        except PermissionError:
            self.skipTest("outer sandbox denies Unix sockets")
        finally:
            probe.close()
        prepare(self.executable, self.evidence)
        report = audit_cli_gate(self.evidence)
        self.assertTrue(report["gate_rejection_verified"], report)
        self.assertTrue(report["supervisor_stopped"], report)
        self.assertFalse(self.marker.exists())
        self.assertFalse(report["phase2_complete"])

    def test_cli_gate_audit_refuses_weakened_specification(self) -> None:
        prepare(self.executable, self.evidence)
        path = self.evidence / "coding-task.json"
        value = json.loads(path.read_text())
        value["requirements"]["forced_cleanup"] = False
        path.write_text(json.dumps(value))
        with self.assertRaises(ValueError):
            audit_cli_gate(self.evidence)
        self.assertFalse((self.evidence / "state").exists())
        self.assertFalse(self.marker.exists())
