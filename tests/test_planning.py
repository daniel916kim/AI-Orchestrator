"""Planning contracts are bounded and cannot grant execution authority."""

import copy
import json
import os
import tempfile
import unittest
from dataclasses import replace
from pathlib import Path
from typing import Any
from unittest.mock import patch

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.models import RunLimits
from ai_orchestrator.domain.planning import (
    AcceptanceMode,
    AuthorityEnvelope,
    PlanningLimits,
    RoleContract,
    bounded_json,
)
from ai_orchestrator.orchestration.planning import (
    load_authority,
    load_goal,
    load_proposal,
    load_submission,
    normalize_authority,
    parse_goal,
    parse_proposal,
    proposal_graph,
    save_authority,
)
from ai_orchestrator.orchestration.submission import RunSpec, SpecificationError
from ai_orchestrator.orchestration.workspaces import RepositorySnapshot, git


class PlanningTests(unittest.TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.root.chmod(0o700)
        self.mapping: dict[str, Any] = {
            "schema_version": 4,
            "goal": "Produce and consume evidence",
            "repository": ".",
            "base_revision": "HEAD",
            "allowed_profiles": ["worker", "planner"],
            "planner": {"profile": "planner"},
            "requirements": {"forced_cleanup": False},
            "checks": [{"name": "unit", "argv": ["python", "-m", "unittest"]}],
            "required_checks": ["unit"],
            "combined_checks": ["unit"],
        }
        self.proposal: dict[str, Any] = {
            "schema_version": 1,
            "tasks": [
                {"key": "producer", "brief": "Write data", "artifact_paths": ["data.txt"]},
                {
                    "key": "consumer",
                    "brief": "Use evidence",
                    "artifact_paths": ["result.txt"],
                    "dependencies": ["producer"],
                    "profile_preferences": ["worker"],
                    "artifact_inputs": [
                        {
                            "dependency": "producer",
                            "artifact": "data.txt",
                            "input_path": ".ai-orchestrator-inputs/data.txt",
                        }
                    ],
                },
            ],
        }
        self.spec = parse_goal(self.mapping, base_dir=self.root)
        self.authority = AuthorityEnvelope(replace(self.spec, base_revision="a" * 40))

    def test_submission_loader_preserves_explicit_specification_string_limits(self) -> None:
        path = self.root / "explicit.json"
        path.write_text(
            json.dumps(
                {
                    "schema_version": 1,
                    "repository": ".",
                    "base_revision": "HEAD",
                    "brief": "Write",
                    "client_profile": "worker",
                    "artifact_paths": ["result.txt"],
                    "artifact_rules": [{"path": "result.txt", "expected_text": "x" * 40000}],
                }
            )
        )
        self.assertEqual(load_submission(path), RunSpec.load(path))
        path.write_text(json.dumps(self.mapping))
        self.assertEqual(load_submission(path), load_goal(path))

    def test_defaults_roundtrip_and_maximum_execution_envelope(self) -> None:
        self.assertEqual(self.spec.acceptance_mode, AcceptanceMode.REVIEW)
        self.assertEqual(self.spec.limits.max_sessions, 2)
        self.assertEqual(self.spec.planner.active_seconds, 1800)
        self.assertIsNone(self.spec.synthesis)
        self.assertEqual(self.authority.maximum_active_seconds, 65 * 1800)
        self.assertEqual(self.spec, parse_goal(self.spec.to_mapping(), base_dir=self.root))
        custom = self.mapping | {
            "limits": {"max_sessions": 1, "active_seconds_per_task": 7},
            "planner": {"profile": "planner", "active_seconds": 3},
            "synthesis": {"profile": "worker"},
            "planning_limits": {"max_tasks": 2},
            "acceptance_mode": "validated",
        }
        spec = parse_goal(custom, base_dir=self.root)
        self.assertEqual(
            AuthorityEnvelope(replace(spec, base_revision="b" * 64)).maximum_active_seconds, 24
        )
        self.assertEqual(spec, parse_goal(spec.to_mapping(), base_dir=self.root))
        defaults = RunLimits(1, 11, 900)
        spec = parse_goal(self.mapping, base_dir=self.root, defaults=defaults)
        self.assertEqual(spec.limits, defaults)
        self.assertEqual(spec.planner.active_seconds, 11)

    def test_envelope_storage_digest_and_immutability(self) -> None:
        path = self.root / "authority.json"
        save_authority(path, self.authority)
        self.assertEqual(load_authority(path), self.authority)
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        before = path.read_bytes()
        save_authority(path, self.authority)
        self.assertEqual(path.read_bytes(), before)
        changed = AuthorityEnvelope(replace(self.authority.specification, goal="Different goal"))
        self.assertNotEqual(changed.fingerprint(), self.authority.fingerprint())
        with self.assertRaises(SpecificationError):
            save_authority(path, changed)
        data = json.loads(before)
        data["envelope"]["specification"]["goal"] = "tampered"
        path.write_text(json.dumps(data))
        with self.assertRaises(SpecificationError):
            load_authority(path)

    def test_preflight_resolves_base_without_state_and_rejects_capacity(self) -> None:
        config = AppConfig(self.root / "state", self.root)
        snapshot = RepositorySnapshot(self.root, "b" * 40, True)
        with (
            patch("ai_orchestrator.orchestration.planning.select_profile") as select,
            patch(
                "ai_orchestrator.orchestration.planning.inspect_repository", return_value=snapshot
            ) as inspect,
        ):
            envelope = normalize_authority(self.spec, config)
            self.assertEqual(envelope.specification.base_revision, snapshot.commit)
            self.assertEqual(select.call_count, 2)
            inspect.assert_called_once_with(self.root, "HEAD")
            with self.assertRaises(SpecificationError):
                normalize_authority(replace(self.spec, limits=RunLimits(3, 1800, 0)), config)
        self.assertFalse(config.state_dir.exists())
        with (
            patch("ai_orchestrator.orchestration.planning.select_profile", side_effect=ValueError),
            patch("ai_orchestrator.orchestration.planning.inspect_repository") as inspect,
        ):
            with self.assertRaises(ValueError):
                normalize_authority(self.spec, config)
            inspect.assert_not_called()

    def test_authority_publication_cannot_overwrite_a_concurrent_save(self) -> None:
        path = self.root / "authority.json"
        changed = AuthorityEnvelope(replace(self.authority.specification, goal="Different goal"))
        link = os.link

        def publish_first(source: Path, destination: Path) -> None:
            with patch("ai_orchestrator.orchestration.planning.os.link", side_effect=link):
                save_authority(path, changed)
            link(source, destination)

        with patch("ai_orchestrator.orchestration.planning.os.link", side_effect=publish_first):
            with self.assertRaises(SpecificationError):
                save_authority(path, self.authority)
        self.assertEqual(load_authority(path), changed)
        self.assertEqual(tuple(self.root.iterdir()), (path,))

        path.unlink()
        changed = self.authority
        with patch("ai_orchestrator.orchestration.planning.os.link", side_effect=publish_first):
            save_authority(path, self.authority)
        self.assertEqual(load_authority(path), self.authority)
        self.assertEqual(tuple(self.root.iterdir()), (path,))

    def test_authority_storage_uses_bounded_canonical_encoding(self) -> None:
        spec = parse_goal(
            self.mapping | {"checks": [{"name": "unit", "argv": ["python", *([""] * 12000)]}]},
            base_dir=self.root,
        )
        authority = AuthorityEnvelope(replace(spec, base_revision="a" * 40))
        self.assertGreater(len(json.dumps(authority.to_mapping(), indent=2)), 128 * 1024)
        path = self.root / "authority.json"
        save_authority(path, authority)
        self.assertLessEqual(path.stat().st_size, 128 * 1024)
        self.assertEqual(load_authority(path), authority)

    def test_preflight_bounds_the_complete_saved_envelope(self) -> None:
        spec = parse_goal(
            self.mapping
            | {
                "base_revision": "a" * 40,
                "checks": [{"name": "unit", "argv": ["python", *(["x" * 32768] * 3), ""]}],
            },
            base_dir=self.root,
        )
        remaining = 128 * 1024 - len(bounded_json(AuthorityEnvelope(spec).to_mapping())) - 1
        self.assertTrue(0 < remaining <= 32768)
        check = replace(spec.checks[0], argv=(*spec.checks[0].argv[:-1], "y" * remaining))
        spec = replace(spec, checks=(check,))
        authority = AuthorityEnvelope(spec)
        config = AppConfig(self.root / "state", self.root)
        with (
            patch("ai_orchestrator.orchestration.planning.select_profile"),
            patch(
                "ai_orchestrator.orchestration.planning.inspect_repository",
                return_value=RepositorySnapshot(self.root, spec.base_revision, False),
            ),
            self.assertRaises(SpecificationError),
        ):
            normalize_authority(spec, config)
        with self.assertRaises(SpecificationError):
            save_authority(config.state_dir / "authority.json", authority)
        self.assertFalse(config.state_dir.exists())

    def test_committed_base_is_frozen_without_changing_the_source(self) -> None:
        git(self.root, "init", "-q")
        git(self.root, "config", "user.name", "Planning Fixture")
        git(self.root, "config", "user.email", "fixture@example.invalid")
        tracked = self.root / "tracked.txt"
        tracked.write_text("committed\n")
        git(self.root, "add", "tracked.txt")
        git(self.root, "commit", "-qm", "base")
        commit = git(self.root, "rev-parse", "HEAD").decode().strip()
        tracked.write_text("uncommitted user work\n")
        config = AppConfig(self.root / "state", self.root)
        with patch("ai_orchestrator.orchestration.planning.select_profile"):
            authority = normalize_authority(self.spec, config)
        self.assertEqual(authority.specification.base_revision, commit)
        self.assertEqual(tracked.read_text(), "uncommitted user work\n")
        self.assertFalse(config.state_dir.exists())
        self.assertEqual(git(self.root, "branch", "--format=%(refname)").count(b"\n"), 1)

    def test_proposal_roundtrip_preserves_inherited_authority(self) -> None:
        proposal = parse_proposal(self.proposal, self.authority)
        self.assertEqual(proposal, parse_proposal(proposal.to_mapping(), self.authority))
        graph = proposal_graph(proposal, self.authority)
        self.assertEqual(graph.schema_version, 3)
        self.assertEqual(graph.base_revision, "a" * 40)
        self.assertEqual(graph.topological_keys(), ("producer", "consumer"))
        self.assertEqual(graph.tasks[1].execution.client_candidates, ("worker",))
        for task in graph.tasks:
            self.assertEqual(task.execution.checks, self.spec.checks)
            self.assertEqual(task.execution.requirements, self.spec.requirements)
            self.assertEqual(task.execution.limits.active_seconds_per_task, 1800)
        self.assertEqual(graph.combined_checks, self.spec.checks)
        self.assertEqual(graph, RunSpec.from_mapping(graph.to_mapping(), base_dir=self.root))

    def test_goal_rejects_unknown_invalid_and_expanded_contracts(self) -> None:
        cases = [
            self.mapping | {key: value}
            for key, value in (
                ("schema_version", True),
                ("schema_version", 3),
                ("unknown", 1),
                ("goal", "a" * 32769),
                ("base_revision", "--option"),
                ("allowed_profiles", []),
                ("allowed_profiles", ["worker", "worker"]),
                ("planner", {"profile": "unauthorized"}),
                ("planner", {"profile": "planner", "active_seconds": True}),
                ("planner", {"profile": "planner", "active_seconds": 0}),
                ("planner", {"profile": "planner", "retries": 2}),
                ("synthesis", [{"profile": "worker"}]),
                ("required_checks", ["unknown"]),
                ("combined_checks", ["unknown"]),
                ("requirements", {"needs_write": False}),
                ("requirements", {"deny_network": 1}),
                ("acceptance_mode", "auto"),
                ("limits", {"max_sessions": True}),
                ("limits", {"active_seconds_per_task": float("inf")}),
                ("planning_limits", {"max_tasks": 65}),
                ("planning_limits", {"max_edges": 257}),
                ("planning_limits", {"context_bytes": 32769}),
                ("planning_limits", {"proposal_bytes": 131073}),
                ("planning_limits", {"synthesis_bytes": 131073}),
                ("planning_limits", {"graph_bytes": 131073}),
                ("planning_limits", {"max_tasks": True}),
                ("context", ["x" * 32768, "y"]),
            )
        ]
        for value in cases:
            with self.subTest(value=value), self.assertRaises(SpecificationError):
                parse_goal(value, base_dir=self.root)
        with self.assertRaises(ValueError):
            RoleContract("worker", float("nan"))
        with self.assertRaises(ValueError):
            PlanningLimits(max_tasks=0)
        with self.assertRaises(ValueError):
            AuthorityEnvelope(self.spec)

    def test_proposals_cannot_supply_policy_commands_or_unknown_checks(self) -> None:
        for key, value in (
            ("repository", "/tmp/other"),
            ("base_revision", "HEAD"),
            ("client_profile", "worker"),
            ("requirements", {}),
            ("limits", {}),
            ("checks", [{"name": "new", "argv": ["sh"]}]),
            ("profile_preferences", ["unknown"]),
            ("checks", ["unknown"]),
            ("source_mode", "dependencies"),
            ("credentials", "secret"),
            ("scheduler", "launch"),
            ("artifact_rules", []),
        ):
            proposal = copy.deepcopy(self.proposal)
            proposal["tasks"][0][key] = value
            with self.subTest(key=key), self.assertRaises(SpecificationError):
                parse_proposal(proposal, self.authority)
        with self.assertRaises(SpecificationError):
            parse_proposal(self.proposal | {"repository": "/tmp"}, self.authority)

    def test_graph_attacks_and_smaller_user_bounds(self) -> None:
        for key, value in (
            ("key", "consumer"),
            ("dependencies", ["missing"]),
            ("dependencies", ["consumer"]),
            ("artifact_paths", ["../outside"]),
            ("artifact_paths", [".git/config"]),
            ("artifact_paths", ["out", "OUT/child"]),
            ("artifact_paths", [f"out{i}" for i in range(65)]),
        ):
            proposal = copy.deepcopy(self.proposal)
            proposal["tasks"][0][key] = value
            with self.subTest(key=key), self.assertRaises(SpecificationError):
                parse_proposal(proposal, self.authority)
        for cap_name, cap_value in (
            ("max_tasks", 1),
            ("max_edges", 0),
            ("proposal_bytes", 100),
            ("graph_bytes", 100),
            ("brief_bytes", 100),
        ):
            spec = replace(
                self.authority.specification,
                planning_limits=PlanningLimits(**{cap_name: cap_value}),
            )
            with self.subTest(key=cap_name), self.assertRaises(SpecificationError):
                parse_proposal(self.proposal, AuthorityEnvelope(spec))
        for key, value in (
            ("dependency", "unknown"),
            ("artifact", "undeclared"),
            ("input_path", "ordinary"),
        ):
            proposal = copy.deepcopy(self.proposal)
            proposal["tasks"][1]["artifact_inputs"][0][key] = value
            with self.subTest(key=key), self.assertRaises(SpecificationError):
                parse_proposal(proposal, self.authority)

    def test_proposal_versions_counts_and_composed_briefs_are_bounded(self) -> None:
        for version in (True, 0, 2, "1"):
            with self.subTest(version=version), self.assertRaises(SpecificationError):
                parse_proposal(self.proposal | {"schema_version": version}, self.authority)
        for count, dense in ((65, False), (24, True)):
            tasks = [
                {
                    "key": f"t{i}",
                    "brief": "Write output",
                    "artifact_paths": ["out"],
                    "dependencies": [f"t{j}" for j in range(i)] if dense else [],
                }
                for i in range(count)
            ]
            with self.assertRaises(SpecificationError):
                parse_proposal({"schema_version": 1, "tasks": tasks}, self.authority)
        proposal = copy.deepcopy(self.proposal)
        proposal["tasks"][0]["brief"] = "a" * 32768
        with self.assertRaises(SpecificationError):
            parse_proposal(proposal, self.authority)
        cases = (
            b'{"schema_version":1,"tasks":[],"tasks":[]}',
            b'{"schema_version":1,"tasks":[{"key":"first","key":"second"}]}',
        )
        path = self.root / "duplicate.json"
        for raw in cases:
            path.write_bytes(raw)
            with self.assertRaises(SpecificationError):
                load_proposal(path, self.authority)

    def test_files_reject_duplicate_keys_depth_size_and_nonregular_inputs(self) -> None:
        path = self.root / "input.json"
        for raw in (
            b'{"schema_version":4,"schema_version":4}',
            b"\xff",
            b"{}",
            b"[" * 1000 + b"0" + b"]" * 1000,
            b" " * 131073,
        ):
            path.write_bytes(raw)
            with self.assertRaises(SpecificationError):
                load_goal(path)
            with self.assertRaises(SpecificationError):
                load_proposal(path, self.authority)
        path.write_text(json.dumps(self.spec.to_mapping()))
        self.assertEqual(load_goal(path), self.spec)
        path.write_text(json.dumps(self.proposal))
        self.assertEqual(load_proposal(path, self.authority).to_mapping()["schema_version"], 1)
        link = self.root / "link"
        link.symlink_to(path)
        with self.assertRaises(OSError):
            load_goal(link)
        fifo = self.root / "fifo"
        os.mkfifo(fifo)
        with self.assertRaises(SpecificationError):
            load_goal(fifo)
        cyclic: list[object] = []
        cyclic.append(cyclic)
        with self.assertRaises(SpecificationError):
            bounded_json(cyclic)
        with self.assertRaises(SpecificationError):
            bounded_json({"x": float("nan")})
        self.assertFalse((self.root / "state").exists())
