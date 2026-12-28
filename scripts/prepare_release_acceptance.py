"""Prepare private recovery/limit/maintenance cases; launch no clients, read no login data."""

import argparse
import json
import os
import sys
from collections.abc import Sequence
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.registry import validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.ipc import MAX_SOCKET_PATH
from ai_orchestrator.orchestration.submission import RunSpec
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git
from scripts.prepare_cli_acceptance import private_json, private_text
from scripts.prepare_graph_acceptance import source_snapshot
from scripts.prepare_mixed_acceptance import profile_toml

CASES = ("crash", "limit", "maintenance")
LIMIT_SECONDS = 30
ROTATION_CAP = 512
SHORT_RESULT = "done\n"
SHORT_BRIEF = (
    "Write result.txt containing exactly the line 'done' followed by a newline. "
    "Do not run shell commands, network tools or agents."
)
# Many separate writes keep the task running long enough to interrupt, with file tools only.
LONG_BRIEF = (
    "Using only file writing, create note-001.txt through note-{count:03}.txt one at a time, "
    "each containing only its number, then write result.txt containing 'done'. "
    "Do not batch writes, run shell commands, use network tools or spawn agents."
)
CODEX_LIMIT_BRIEF = (
    "Run python3 -c 'import time; time.sleep(60)' exactly once synchronously in the workspace. "
    "Wait for that command to return before writing result.txt containing 'done'. "
    "Do not background the command, use network tools or spawn agents."
)


def _graph(
    repository: Path, head: str, client: str, brief: str, limits: dict[str, object]
) -> dict[str, object]:
    task: dict[str, object] = {"key": "only", "brief": brief, "artifact_paths": ["result.txt"]}
    if brief == SHORT_BRIEF:
        task["artifact_rules"] = [{"path": "result.txt", "expected_text": SHORT_RESULT}]
    spec = RunSpec.from_mapping(
        {
            "schema_version": 2,
            "goal": "Release acceptance",
            "repository": str(repository),
            "base_revision": head,
            "client_profile": client,
            "requirements": {"forced_cleanup": True},
            "limits": {"max_sessions": 1, **limits},
            "tasks": [task],
        },
        base_dir=repository.parent,
    )
    return spec.to_mapping()


def prepare(config: Path, root: Path, client: str) -> dict[str, object]:
    profile = load_config(config).select_client(client, needs_write=True)
    validate_profile(profile, TaskRequirements(forced_cleanup=True))
    if profile.container is None:
        raise ValueError("release acceptance requires a registered owned container")
    if not root.is_absolute() or root.exists() or root.is_symlink() or not root.parent.is_dir():
        raise ValueError("choose a fresh absolute output directory with an existing parent")
    try:
        git(root.parent, "rev-parse", "--show-toplevel")
    except WorkspaceError:
        pass
    else:
        raise ValueError("private evidence must be outside Git worktrees")
    if len(os.fsencode(root / "maintenance/state/service/ipc.sock")) > MAX_SOCKET_PATH:
        raise ValueError("choose a shorter evidence path")
    root.mkdir(mode=0o700)
    for case in CASES:
        directory = root / case
        directory.mkdir(mode=0o700)
        repository = directory / "source"
        repository.mkdir(mode=0o700)
        private_text(repository / "code.txt", "committed\n")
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
            "Disposable release baseline",
        )
        (repository / "operator.txt").write_text("staged\n")
        git(repository, "add", "operator.txt")
        (repository / "operator.txt").write_text("unstaged\n")
        private_text(repository / "untracked.txt", "operator untracked\n")
        before = source_snapshot(repository)
        head = str(before["head"])
        private_json(directory / "source-before.json", before)
        private_text(
            directory / "config.toml",
            f"state_dir = {json.dumps(str(directory / 'state'))}\n" + profile_toml(profile),
        )
        graph = {
            "crash": _graph(repository, head, client, LONG_BRIEF.format(count=40), {}),
            "limit": _graph(
                repository,
                head,
                client,
                CODEX_LIMIT_BRIEF
                if profile.adapter_kind == "codex"
                else LONG_BRIEF.format(count=60),
                {"active_seconds_per_task": LIMIT_SECONDS},
            ),
            "maintenance": _graph(
                repository,
                head,
                client,
                SHORT_BRIEF,
                {"transcript_bytes_per_session": ROTATION_CAP},
            ),
        }[case]
        private_json(directory / "graph.json", graph)
        if case == "crash":
            private_json(
                directory / "fresh.json", _graph(repository, head, client, SHORT_BRIEF, {})
            )
        private_json(
            directory / "case.json",
            {
                "case": case,
                "client": client,
                "adapter": profile.adapter_kind,
                "version": profile.tested_versions[0],
                "image": profile.container.image,
                "request_id": str(uuid4()),
                "fresh_request_id": str(uuid4()),
                "status": "not_run",
            },
        )
    report: dict[str, object] = {
        "schema_version": 1,
        "status": "prepared_only",
        "real_acceptance_run": False,
        "client": client,
        "cases": dict.fromkeys(CASES, "not_run"),
    }
    private_json(root / "preparation.json", report)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--client", required=True, help="one registered container profile")
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        report = prepare(args.config, args.output_dir.expanduser().absolute(), args.client)
    except (OSError, ValueError, RuntimeError):
        print("Release preparation failed; retain private partial evidence.", file=sys.stderr)
        return 1
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
