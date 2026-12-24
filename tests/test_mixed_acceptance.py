"""Synthetic driver evidence is never real-client acceptance. No model tasks run here."""

import copy
import io
import json
import os
import subprocess
import tempfile
import unittest
from contextlib import redirect_stderr
from pathlib import Path
from typing import Any
from unittest.mock import patch

from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.submission import RunSpec
from ai_orchestrator.storage.database import Database
from scripts.prepare_graph_acceptance import source_snapshot
from scripts.prepare_mixed_acceptance import CASES, prepare
from scripts.run_graph_acceptance import Acceptance
from scripts.run_mixed_acceptance import MixedAcceptance, main


class MixedAcceptanceTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.engine = self.root / "docker"
        self.engine.write_text("#!/bin/sh\nexit 99\n")
        self.engine.chmod(0o700)
        self.config = self.root / "template.toml"
        examples = Path(__file__).resolve().parents[1] / "examples"
        codex = (examples / "orchestrator-container.toml").read_text()
        claude = (examples / "claude-container.toml").read_text().split("[[clients]]", 1)[1]
        self.config.write_text(
            (codex + "\n[[clients]]" + claude).replace('"docker"', json.dumps(str(self.engine)))
        )
        self.evidence = self.root / "e"
        # Acceptance still checks the actual host in production. This fixture certifies none.
        for name, value in (
            ("system", "Darwin"),
            ("machine", "arm64"),
            ("mac_ver", ("26.3", ("", "", ""), "")),
        ):
            host = patch(
                f"ai_orchestrator.adapters.claude_profile.platform.{name}", return_value=value
            )
            host.start()
            self.addCleanup(host.stop)

    def prepare(self) -> dict[str, object]:
        return prepare(self.config, self.evidence)

    def test_private_checked_cases_preserve_registered_policy_without_launch(self) -> None:
        with patch("subprocess.Popen", wraps=subprocess.Popen) as process:
            report = self.prepare()
        self.assertFalse(report["phase4_complete"])
        self.assertFalse(report["real_acceptance_run"])
        self.assertEqual(report["cases"], dict.fromkeys(CASES, "not_run"))
        self.assertEqual(report["manual_attachment"]["status"], "blocked")  # type: ignore[index]
        self.assertTrue(all(call.args[0][0] == "git" for call in process.call_args_list))
        requests = set()
        for case in CASES:
            directory = self.evidence / case
            spec = RunSpec.load(directory / "graph.json")
            self.assertEqual(spec.schema_version, 3)
            self.assertTrue(spec.requirements.forced_cleanup)
            self.assertEqual(spec.max_sessions, 2)
            self.assertTrue(spec.combined_checks)
            self.assertEqual(len(spec.tasks), 3 if case in ("concurrent", "routing") else 2)
            self.assertEqual(
                source_snapshot(directory / "source"),
                json.loads((directory / "source-before.json").read_text()),
            )
            metadata = json.loads((directory / "case.json").read_text())
            requests.add(metadata["request_id"])
            for task in spec.tasks:
                name = "claude-linux" if task.key == "right" else "codex-linux"
                if case == "routing":
                    self.assertFalse(task.execution.client_profile)
                    self.assertEqual(task.execution.client_candidates[0], name)
                    self.assertEqual(len(task.execution.client_candidates), 2)
                else:
                    self.assertEqual(task.execution.client_profile, name)
                self.assertTrue(task.execution.checks)
                for rule in task.execution.artifact_rules:
                    assert rule.expected_text is not None
                    (directory / "source" / rule.path).write_text(rule.expected_text)
            checked = subprocess.run(
                spec.combined_checks[0].argv, cwd=directory / "source", capture_output=True
            )
            self.assertEqual(checked.returncode, 0, checked.stderr)
            right = spec.tasks[1].execution
            self.assertNotIn("probe_tool.py right", right.brief)
            profiles = load_config(directory / "config.toml")
            claude = profiles.select_client("claude-linux")
            self.assertEqual(claude.adapter_kind, "claude")
            self.assertEqual(claude.arguments, ())
            self.assertEqual(claude.capabilities.live_input.value, "unsupported")
            self.assertFalse((directory / "state").exists())
            self.assertEqual(os.stat(directory).st_mode & 0o777, 0o700)
            self.assertEqual(os.stat(directory / "config.toml").st_mode & 0o777, 0o600)
        self.assertEqual(len(requests), 4)

    def test_unregistered_claude_and_wrong_adapter_rejected_before_allocation(self) -> None:
        original = self.config.read_text()
        for changed in (
            original.replace("sha256:5de777", "sha256:000000"),
            original.replace('adapter_kind = "claude"', 'adapter_kind = "codex"'),
        ):
            self.config.write_text(changed)
            with self.assertRaises(ValueError):
                self.prepare()
            self.assertFalse(self.evidence.exists())

    def test_opt_in_checked_before_config_state_or_client_access(self) -> None:
        with redirect_stderr(io.StringIO()), patch("subprocess.Popen") as launch:
            with self.assertRaises(SystemExit) as error:
                main(["--case-dir", str(self.evidence)])
        self.assertEqual(error.exception.code, 2)
        launch.assert_not_called()
        self.assertFalse(self.evidence.exists())

    def test_offline_initialization_never_discovers_executables_or_changes_state(self) -> None:
        self.prepare()
        directory = self.evidence / "concurrent"
        (directory / "config.toml").unlink()
        with patch("subprocess.Popen", side_effect=AssertionError("offline launch")):
            acceptance = MixedAcceptance(directory, verify_only=True)
        self.assertIsNone(acceptance.profile)
        self.assertFalse((directory / "state").exists())

    def test_overlap_requires_both_clients_exact_images_mounts_and_distinct_owners(self) -> None:
        self.prepare()
        acceptance = MixedAcceptance(self.evidence / "routing", verify_only=True)
        live, records = [], []
        for key in ("left", "right"):
            name = acceptance.case["profiles"][key]
            profile = acceptance.case["profile_evidence"][name]
            live.append(
                {
                    "key": key,
                    "session": key,
                    "attempt": key,
                    "workspace": key,
                    "client": key,
                    "profile": name,
                    "adapter": profile["adapter"],
                    "scope": {"container_id": key, "token": key},
                }
            )
            records.append(
                {
                    "Id": key,
                    "State": {"Running": True},
                    "Image": profile["image"],
                    "Mounts": [{"Source": key, "Destination": "/workspace"}],
                    "Config": {"Labels": {"ai-orchestrator.owner": key}},
                }
            )
        acceptance.verify_overlap(live, records)
        for field, value in (
            ("Image", "wrong"),
            ("State", {"Running": False}),
            ("Id", "wrong"),
            ("Mounts", []),
        ):
            changed = copy.deepcopy(records)
            changed[1][field] = value
            with self.assertRaises(RuntimeError):
                acceptance.verify_overlap(live, changed)
        live[1]["attempt"] = "left"
        with self.assertRaises(RuntimeError):
            acceptance.verify_overlap(live, records)

    def selection_final(self, acceptance: MixedAcceptance) -> dict[str, Any]:
        graph = RunSpec.load(acceptance.directory / "graph.json")
        selections, clients, tasks = [], [], []
        for task in graph.tasks:
            name = acceptance.case["profiles"][task.key]
            profile = acceptance.case["profile_evidence"][name]
            order = list(task.execution.client_candidates) or [name]
            selections.append(
                {
                    "task_id": task.key,
                    "selected_profile": name,
                    "adapter_kind": profile["adapter"],
                    "tested_version": profile["version"],
                    "candidate_order": order,
                    "eligible_candidates": order,
                    "reason": "first_eligible_in_configured_order"
                    if graph.tasks[0].execution.client_candidates
                    else "explicit_profile",
                    "verified_capabilities": {"containment": {"image": profile["image"]}},
                }
            )
            clients.append(
                {
                    "task_id": task.key,
                    "profile": name,
                    "adapter": profile["adapter"],
                    "version": profile["version"],
                }
            )
            tasks.append({"task_key": task.key, "task_id": task.key})
        return {
            "graph": tasks,
            "client_selections": selections,
            "clients": clients,
            "submission": {"base_commit": graph.base_revision},
        }

    def test_verifier_rejects_fallback_version_drift_and_changed_base(self) -> None:
        self.prepare()
        for case in ("concurrent", "routing"):
            acceptance = MixedAcceptance(self.evidence / case, verify_only=True)
            acceptance.run_id = "fixture-run"
            final = self.selection_final(acceptance)
            with Database(acceptance.directory / "state") as database:
                database.connection.execute("PRAGMA foreign_keys=OFF")
                for task in final["graph"]:
                    key = task["task_id"]
                    database.connection.execute(
                        "INSERT INTO workspaces VALUES (?,?,?,?,?,?)",
                        (
                            key,
                            key,
                            key,
                            acceptance.run_id,
                            str(self.root / key),
                            json.dumps(
                                {"record": {"base_commit": final["submission"]["base_commit"]}}
                            ),
                        ),
                    )
            # Common result/handoff/cleanup validation has its own production tests.
            with patch.object(Acceptance, "verify_final"):
                acceptance.verify_final(final)
                for collection, field, value in (
                    ("client_selections", "selected_profile", "wrong"),
                    ("client_selections", "tested_version", "changed"),
                    ("client_selections", "candidate_order", []),
                    ("client_selections", "reason", "fallback"),
                    ("clients", "version", "changed"),
                ):
                    changed = copy.deepcopy(final)
                    changed[collection][0][field] = value
                    with self.assertRaises(RuntimeError):
                        acceptance.verify_final(changed)
                with Database(acceptance.directory / "state") as database:
                    database.connection.execute(
                        "UPDATE workspaces SET payload=?",
                        (json.dumps({"record": {"base_commit": "wrong"}}),),
                    )
                with self.assertRaisesRegex(RuntimeError, "run base"):
                    acceptance.verify_final(final)
                with Database(acceptance.directory / "state") as database:
                    database.connection.execute("PRAGMA foreign_keys=OFF")
                    database.connection.execute("DELETE FROM workspaces")
                with self.assertRaisesRegex(RuntimeError, "workspace evidence"):
                    acceptance.verify_final(final)

    def test_handoff_verifier_uses_current_schema_and_rejects_swapped_bindings(self) -> None:
        self.prepare()
        acceptance = MixedAcceptance(self.evidence / "concurrent", verify_only=True)
        acceptance.run_id = "fixture-run"
        with Database(acceptance.directory / "state") as database:
            connection = database.connection
            # Minimal synthetic rows for the production schema/query, never accepted results.
            connection.execute("PRAGMA foreign_keys=OFF")
            connection.execute(
                "INSERT INTO dispatch_reservations "
                "(id,payload_version,task_id,run_id,attempt_id,workspace_id,session_id,"
                "state,cleanup_uncertain) VALUES ('dispatch',1,'summary','fixture-run',"
                "'attempt','workspace','session','running',0)"
            )
            for position, key in enumerate(("left", "right")):
                connection.execute(
                    "INSERT INTO submitted_tasks VALUES (?,?,?,?,?,?)",
                    (key, "fixture-run", key, position, position, "{}"),
                )
                connection.execute(
                    "INSERT INTO handoff_snapshots VALUES (?,?,?,?,?,?,?,?,?)",
                    (key, "fixture-run", key, key, key, f"{key}.txt", 3, "digest", key),
                )
                connection.execute(
                    "INSERT INTO handoff_deliveries VALUES (?,?,?)",
                    ("dispatch", key, f".ai-orchestrator-inputs/{key}.txt"),
                )
            with patch.object(Acceptance, "verify_handoffs"):
                acceptance.verify_handoffs({})
                connection.execute("UPDATE handoff_snapshots SET path='wrong.txt' WHERE id='right'")
                with self.assertRaisesRegex(RuntimeError, "bindings"):
                    acceptance.verify_handoffs({})

    def test_live_observation_requires_submitted_running_sessions_and_owned_scopes(self) -> None:
        self.prepare()
        acceptance = MixedAcceptance(self.evidence / "concurrent")
        acceptance.run_id = "fixture-run"
        with Database(acceptance.directory / "state") as database:
            connection = database.connection
            connection.execute("PRAGMA foreign_keys=OFF")
            for position, key in enumerate(("left", "right")):
                connection.execute(
                    "INSERT INTO submitted_tasks VALUES (?,?,?,?,?,?)",
                    (key, "fixture-run", key, position, position, "{}"),
                )
                connection.execute(
                    "INSERT INTO attempts "
                    "(id,task_id,run_id,profile_id,workspace_id,state,payload) "
                    "VALUES (?,?,?,?,?,?,?)",
                    (
                        key,
                        key,
                        "fixture-run",
                        key,
                        key,
                        "running",
                        json.dumps({"record": {"submission": "submitted"}}),
                    ),
                )
                connection.execute(
                    "INSERT INTO workspaces VALUES (?,?,?,?,?,?)",
                    (key, key, key, "fixture-run", str(self.root / key), "{}"),
                )
                connection.execute(
                    "INSERT INTO sessions VALUES (?,?,?,?,?,?)",
                    (
                        key,
                        key,
                        key,
                        "fixture-run",
                        "running",
                        json.dumps({"record": {"state": "running", "client_session_id": key}}),
                    ),
                )
                scope = acceptance.directory / "state/containers" / key
                scope.mkdir(parents=True)
                (scope / "scope.json").write_text(json.dumps({"state": "created"}))
            self.assertEqual([item["adapter"] for item in acceptance.live()], ["codex", "claude"])
            connection.execute(
                "UPDATE attempts SET payload=? WHERE id='right'",
                (json.dumps({"record": {"submission": "uncertain"}}),),
            )
            self.assertEqual(acceptance.live(), [])


if __name__ == "__main__":
    unittest.main()
