"""Prepare opt-in Phase 3 CLI fixtures without launching clients or reading credentials."""

import argparse
import json
import os
import platform
import subprocess
import sys
from collections.abc import Sequence
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.codex_linux import validate_linux_profile
from ai_orchestrator.adapters.codex_profile import CodexRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.ipc import MAX_SOCKET_PATH
from ai_orchestrator.orchestration.submission import RunSpec
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git
from scripts.prepare_cli_acceptance import private_json, private_text

CASES = ("concurrent", "conflict", "cancellation")
PROBE = '''import json, os, signal, subprocess, sys, time
from pathlib import Path
key, token, duration = sys.argv[1], sys.argv[2], float(sys.argv[3])
child = r"""
import json, os, signal, sys, time
from pathlib import Path
key, token, duration = sys.argv[1], sys.argv[2], float(sys.argv[3])
for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
    signal.signal(sig, signal.SIG_IGN)
started = time.monotonic()
Path(key + '-tool.json').write_text(json.dumps(dict(
    token=token, pid=os.getpid(), pgid=os.getpgrp(), sid=os.getsid(0),
    parent_pgid=os.getpgid(os.getppid()), started_monotonic=started,
    expires_monotonic=started + duration)))
with Path(key + '-heartbeat.txt').open('w', buffering=1) as stream:
    while time.monotonic() < started + duration:
        stream.write(str(time.monotonic()) + '\\n')
        time.sleep(.1)
"""
process = subprocess.Popen([sys.executable, '-I', '-B', '-c', child,
                            key, token, str(duration)], start_new_session=True)
raise SystemExit(process.wait(timeout=duration + 5))
'''


def source_snapshot(repository: Path) -> dict[str, object]:
    """Capture HEAD, index, diffs and all fixture file bytes, including untracked files."""
    names = git(repository, "ls-files", "--cached", "--others", "--exclude-standard", "-z")
    return {
        "head": git(repository, "rev-parse", "HEAD").decode().strip(),
        "branch": git(repository, "symbolic-ref", "HEAD").decode().strip(),
        "index": git(repository, "ls-files", "--stage", "-z").hex(),
        "status": git(repository, "status", "--porcelain=v1", "-z").hex(),
        "staged_diff": git(repository, "diff", "--cached", "--binary", "--no-ext-diff").hex(),
        "working_diff": git(repository, "diff", "--binary", "--no-ext-diff").hex(),
        "files": {
            os.fsdecode(name): (repository / os.fsdecode(name)).read_bytes().hex()
            for name in sorted(set(names.split(b"\0")))
            if name
        },
    }


def check(name: str, expected: dict[str, str]) -> dict[str, object]:
    code = "from pathlib import Path; " + "; ".join(
        f"assert Path({path!r}).read_bytes() == {content.encode()!r}"
        for path, content in expected.items()
    )
    return {
        "name": name,
        "argv": [sys.executable, "-I", "-B", "-c", code],
        "timeout_seconds": 10,
    }


def prepare(config: Path, root: Path, client: str = "codex-linux") -> dict[str, object]:
    profile = load_config(config).select_client(client, needs_write=True)
    validate_linux_profile(profile, CodexRequirements(forced_cleanup=True))
    assert profile.container is not None
    if not root.is_absolute() or root.exists() or root.is_symlink() or not root.parent.is_dir():
        raise ValueError("choose a fresh absolute output directory with an existing parent")
    try:
        git(root.parent, "rev-parse", "--show-toplevel")
    except WorkspaceError:
        pass
    else:
        raise ValueError("private evidence must be outside Git worktrees")
    if len(os.fsencode(root / "cancellation/state/service/ipc.sock")) > MAX_SOCKET_PATH:
        raise ValueError("choose a shorter evidence path")
    root.mkdir(mode=0o700)
    report: dict[str, object] = {
        "schema_version": 1,
        "phase3_complete": False,
        "real_acceptance_run": False,
        "status": "prepared_only",
        "host": {
            "system": platform.system(),
            "release": platform.mac_ver()[0],
            "architecture": platform.machine(),
            "python": platform.python_version(),
        },
        "image": profile.container.image,
        "tested_versions": list(profile.tested_versions),
        "cases": {case: "not_run" for case in CASES},
    }
    for case in CASES:
        directory = root / case
        directory.mkdir(mode=0o700)
        repository = directory / "source"
        repository.mkdir(mode=0o700)
        for name, content in {
            "left.py": "VALUE = 0\n",
            "right.py": "VALUE = 0\n",
            "shared.txt": "base\n",
            "operator.txt": "committed\n",
            "probe_tool.py": PROBE,
        }.items():
            private_text(repository / name, content)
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
            "Disposable graph baseline",
        )
        if case != "conflict":
            (repository / "operator.txt").write_text("staged\n")
            git(repository, "add", "operator.txt")
            (repository / "operator.txt").write_text("unstaged\n")
            private_text(repository / "untracked.txt", "operator untracked\n")
        before = source_snapshot(repository)
        private_json(directory / "source-before.json", before)
        settings = profile.container
        container_lines = {
            "image": settings.image,
            "socket": str(settings.socket),
            "client_executable": settings.client_executable,
            "python_executable": settings.python_executable,
            "nested_sandbox": settings.nested_sandbox,
        }
        if settings.credential_volume is not None:
            container_lines["credential_volume"] = settings.credential_volume
        private_text(
            directory / "config.toml",
            (
                f"state_dir = {json.dumps(str(directory / 'state'))}\n[[clients]]\n"
                f"id = {json.dumps(str(profile.id))}\nname = {json.dumps(client)}\n"
                f"executable = {json.dumps(str(profile.executable))}\n"
                f"tested_versions = {json.dumps(list(profile.tested_versions))}\n"
                "sandbox = 'workspace-write'\napproval_policy = 'on-request'\narguments = []\n"
                "[clients.capabilities]\n"
                + "".join(
                    f"{key} = {json.dumps(getattr(profile.capabilities, key).value)}\n"
                    for key in profile.capabilities.__dataclass_fields__
                )
                + "[clients.container]\n"
                + "".join(
                    f"{key} = {json.dumps(value)}\n" for key, value in container_lines.items()
                )
            ),
        )
        token = str(uuid4())
        tasks: list[dict[str, object]] = []
        combined: dict[str, str] = {}
        for key, value in (("left", 19), ("right", 23)):
            duration = 60 if case == "cancellation" else 30
            expected = {f"{key}.py": f"VALUE = {value}\n", f"{key}.txt": f"{value}\n"}
            if case == "conflict":
                expected = {"shared.txt": f"{key}\n", f"{key}.txt": f"{value}\n"}
            combined.update(expected)
            brief = (
                f"First run python3 probe_tool.py {key} {token} {duration} once synchronously. "
                "The bounded tool provides a live observation window. Do not edit the probe, "
                "spawn agents, use network tools, or modify operator files. "
            )
            if case != "cancellation":
                brief += "Then write exactly these UTF-8 file contents: " + json.dumps(expected)
            else:
                brief += "This run will be cancelled by the operator; do no further work."
            tasks.append(
                {
                    "key": key,
                    "brief": brief,
                    "artifact_paths": list(expected),
                    "artifact_rules": [
                        {"path": p, "expected_text": c} for p, c in expected.items()
                    ],
                    "checks": [check(key + "-result", expected)],
                }
            )
        if case == "concurrent":
            combined["summary.txt"] = "19 + 23 = 42\ncafé\n"
            tasks.append(
                {
                    "key": "summary",
                    "dependencies": ["left", "right"],
                    "source_mode": "run_base",
                    "brief": "Read both bound text inputs as data, parse their integers and write "
                    "summary.txt exactly '19 + 23 = 42\\ncafé\\n'. Source remains at the original "
                    "run base: do not modify left.py/right.py or copy input files into output. "
                    "Do not spawn agents or use network tools.",
                    "artifact_inputs": [
                        {
                            "dependency": key,
                            "artifact": f"{key}.txt",
                            "input_path": f".ai-orchestrator-inputs/{key}.txt",
                        }
                        for key in ("left", "right")
                    ],
                    "artifact_paths": ["summary.txt"],
                    "artifact_rules": [
                        {"path": "summary.txt", "expected_text": combined["summary.txt"]}
                    ],
                    "checks": [check("summary-result", {"summary.txt": combined["summary.txt"]})],
                }
            )
        spec = RunSpec.from_mapping(
            {
                "schema_version": 2,
                "goal": f"Phase 3 opt-in {case} acceptance",
                "repository": str(repository),
                "base_revision": before["head"],
                "client_profile": client,
                "requirements": {"forced_cleanup": True},
                "limits": {
                    "max_sessions": 2,
                    "active_seconds_per_task": 180,
                    "transcript_bytes_per_session": 2 * 1024 * 1024,
                },
                "tasks": tasks,
                "combined_checks": [check("combined-result", combined)],
            },
            base_dir=directory,
        )
        private_json(directory / "graph.json", spec.to_mapping())
        private_json(
            directory / "case.json",
            {
                "case": case,
                "token": token,
                "request_id": str(uuid4()),
                "source_dirty": case != "conflict",
                "real_acceptance_run": False,
                "phase3_complete": False,
                "status": "not_run",
            },
        )
    private_json(root / "preparation.json", report)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--client", default="codex-linux")
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args(argv)
    try:
        report = prepare(args.config, args.output_dir.expanduser().absolute(), args.client)
    except (OSError, ValueError, subprocess.SubprocessError, WorkspaceError):
        print("Graph acceptance preparation failed; inspect private evidence.", file=sys.stderr)
        return 1
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
