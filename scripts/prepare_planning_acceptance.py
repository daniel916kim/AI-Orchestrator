"""Prepare private goal acceptance cases without launching clients or reading logins."""

import argparse
import json
import os
import platform
import sys
from collections.abc import Sequence
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.registry import validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.ipc import MAX_SOCKET_PATH
from ai_orchestrator.orchestration.planning import parse_goal
from ai_orchestrator.orchestration.submission import RunSpec
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git
from scripts.prepare_cli_acceptance import private_json, private_text
from scripts.prepare_graph_acceptance import check, source_snapshot
from scripts.prepare_mixed_acceptance import profile_toml

CASES = ("review", "validated", "reject", "cancel-planner", "cancel-synthesis", "partial", "graph")
OUTPUTS = {"left.txt": "19\n", "right.txt": "23\n", "summary.txt": "19 + 23 = 42\n"}
GOAL = (
    "Plan exactly three tasks: two independent producers and one dependent consumer. "
    "One producer writes left.txt exactly '19\\n', the other writes right.txt exactly '23\\n'. "
    "The consumer must read both declared artifact inputs and write summary.txt exactly "
    "'19 + 23 = 42\\n'. Declare only each task's own output. Use run-base source semantics. "
    "Choose your own task keys and input paths inside .ai-orchestrator-inputs/. "
    "Workers must not modify operator.txt, use network tools or spawn agents. "
    "Do not add worker checks; the user already supplies combined checks. "
    "Every task brief must be self-contained: workers receive only their own brief and "
    "declared inputs, never this overall goal or another task's brief. Copy the full exact "
    "command, output path, expected bytes and restrictions into each applicable task brief. "
    "Do not refer workers to instructions or commands elsewhere in the goal. "
)


def prepare(config: Path, root: Path, client: str) -> dict[str, object]:
    profile = load_config(config).select_client(client, needs_write=True)
    validate_profile(profile, TaskRequirements(forced_cleanup=True))
    if profile.container is None:
        raise ValueError("planning acceptance requires a registered owned container")
    if not root.is_absolute() or root.exists() or root.is_symlink() or not root.parent.is_dir():
        raise ValueError("choose a fresh absolute output directory with an existing parent")
    try:
        git(root.parent, "rev-parse", "--show-toplevel")
    except WorkspaceError:
        pass
    else:
        raise ValueError("private evidence must be outside Git worktrees")
    if len(os.fsencode(root / "cancel-synthesis/state/service/ipc.sock")) > MAX_SOCKET_PATH:
        raise ValueError("choose a shorter evidence path")
    root.mkdir(mode=0o700)
    for case in CASES:
        directory = root / case
        directory.mkdir(mode=0o700)
        repository = directory / "source"
        repository.mkdir(mode=0o700)
        private_text(repository / "operator.txt", "committed\n")
        git(repository, "init", "-q")
        git(repository, "add", ".")
        git(
            repository,
            "-c",
            "user.name=Acceptance fixture",
            "-c",
            "user.email=acceptance@example.invalid",
            "-c",
            "core.hooksPath=/dev/null",
            "-c",
            "commit.gpgSign=false",
            "commit",
            "-qm",
            "Disposable planning baseline",
        )
        (repository / "operator.txt").write_text("staged\n")
        git(repository, "add", "operator.txt")
        (repository / "operator.txt").write_text("unstaged\n")
        private_text(repository / "untracked.txt", "operator untracked\n")
        baseline = source_snapshot(repository)
        private_json(directory / "source-before.json", baseline)
        private_text(
            directory / "config.toml",
            f"state_dir = {json.dumps(str(directory / 'state'))}\n" + profile_toml(profile),
        )
        # File-only Claude cannot use a sleep command. Separate writes create a bounded
        # observation window; failure to observe actual overlap remains inconclusive.
        window = (
            "Each producer must first run python3 -c 'import time; time.sleep(20)' once "
            "synchronously, then write its output. Do not background commands. "
            if profile.adapter_kind == "codex"
            else "Each producer must first write twelve separate scratch files named after "
            "its output stem, one file tool call at a time, then write its declared output. "
        )
        combined = check("combined-result", OUTPUTS)
        spec: dict[str, object] = {
            "schema_version": 4,
            "goal": GOAL + window,
            "repository": str(repository),
            "base_revision": baseline["head"],
            "allowed_profiles": [client],
            "planner": {"profile": client, "active_seconds": 180},
            "synthesis": {"profile": client, "active_seconds": 180},
            "requirements": {"forced_cleanup": True},
            "limits": {
                "max_sessions": 2,
                "active_seconds_per_task": 180,
                "transcript_bytes_per_session": 2 * 1024 * 1024,
            },
            "planning_limits": {"max_tasks": 3, "max_edges": 2},
            "acceptance_mode": "validated" if case == "validated" else "review",
            "checks": [combined],
            "combined_checks": ["combined-result"],
            "context": ["The committed fixture has no output files. Never edit operator.txt."],
        }
        if case == "partial":
            failure = {
                "name": "reject-right-output",
                "argv": [
                    sys.executable,
                    "-I",
                    "-B",
                    "-c",
                    "from pathlib import Path; assert not Path('right.txt').exists()",
                ],
                "timeout_seconds": 10,
            }
            spec["checks"] = [combined, failure]
            spec["required_checks"] = ["reject-right-output"]
        if case == "graph":
            spec = RunSpec.from_mapping(
                {
                    "schema_version": 2,
                    "goal": "Explicit graph regression",
                    "repository": str(repository),
                    "base_revision": baseline["head"],
                    "client_profile": client,
                    "limits": {
                        "max_sessions": 2,
                        "active_seconds_per_task": 180,
                        "transcript_bytes_per_session": 2 * 1024 * 1024,
                    },
                    "requirements": {"forced_cleanup": True},
                    "tasks": [
                        {
                            "key": "explicit",
                            "brief": "Write result.txt exactly 'done\\n'.",
                            "artifact_paths": ["result.txt"],
                            "artifact_rules": [{"path": "result.txt", "expected_text": "done\n"}],
                        }
                    ],
                    "combined_checks": [check("explicit-result", {"result.txt": "done\n"})],
                },
                base_dir=directory,
            ).to_mapping()
        else:
            spec = parse_goal(spec, base_dir=directory).to_mapping()
        private_json(directory / "spec.json", spec)
        private_json(
            directory / "case.json",
            {
                "case": case,
                "client": client,
                "request_id": str(uuid4()),
                "status": "not_run",
                "adapter": profile.adapter_kind,
                "version": profile.tested_versions[0],
                "image": profile.container.image,
                "host": {
                    "system": platform.system(),
                    "release": platform.mac_ver()[0],
                    "architecture": platform.machine(),
                    "python": platform.python_version(),
                },
            },
        )
    report: dict[str, object] = {
        "status": "prepared_only",
        "real_acceptance_run": False,
        "cases": dict.fromkeys(CASES, "not_run"),
    }
    private_json(root / "preparation.json", report)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--client", required=True)
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        print(
            json.dumps(prepare(args.config, args.output_dir.expanduser().absolute(), args.client))
        )
        return 0
    except (OSError, ValueError, RuntimeError):
        print("Planning preparation failed; retain private partial evidence.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
