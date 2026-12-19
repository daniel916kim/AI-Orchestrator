"""Prepare private production-CLI acceptance fixtures; never launch a real AI task.

The optional CLI gate audit submits the unchanged cleanup-required specification
only while recorded forced cleanup is UNKNOWN. It expects pre-submission rejection.
Real coding/detach/cancellation acceptance is a separate manual action described in
docs/CLI_ACCEPTANCE.md. Preparation or a rejected submission is not acceptance.
"""

import argparse
import json
import os
import platform
import subprocess
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.codex_profile import (
    OBSERVED_CAPABILITIES,
    TESTED_VERSION,
    validate_profile,
    verify_version,
)
from ai_orchestrator.config import load_config
from ai_orchestrator.domain.models import Support
from ai_orchestrator.orchestration.ipc import MAX_SOCKET_PATH
from ai_orchestrator.orchestration.submission import TaskSpec
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git
from ai_orchestrator.storage.database import Database

FIXED_SOURCE = "def add(a: int, b: int) -> int:\n    return a + b\n"
EXPECTED_RESULT = "42\ncafé\n"
CHECK_CODE = (
    "from pathlib import Path; scope = {}; "
    "exec(compile(Path('calculator.py').read_text(), 'calculator.py', 'exec'), scope); "
    "assert scope['add'](19, 23) == 42; "
    f"assert Path('result.txt').read_bytes() == {EXPECTED_RESULT.encode()!r}"
)


def private_text(path: Path, content: str) -> None:
    with os.fdopen(os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600), "w") as stream:
        stream.write(content)


def private_json(path: Path, value: object) -> None:
    private_text(path, json.dumps(value, ensure_ascii=True, indent=2) + "\n")


def source_snapshot(repository: Path) -> dict[str, object]:
    return {
        "head": git(repository, "rev-parse", "HEAD").decode().strip(),
        "branch": git(repository, "symbolic-ref", "HEAD").decode().strip(),
        "status": git(repository, "status", "--porcelain=v1", "-z").hex(),
        "staged_diff": git(
            repository, "diff", "--cached", "--binary", "--no-ext-diff", "--no-textconv"
        ).hex(),
        "working_diff": git(repository, "diff", "--binary", "--no-ext-diff", "--no-textconv").hex(),
        "files": {
            name: (repository / name).read_bytes().hex()
            for name in ("calculator.py", "operator.txt", "untracked.txt", "probe_tool.py")
        },
    }


def prepare(executable: Path, root: Path) -> dict[str, object]:
    executable = executable.expanduser().resolve(strict=True)
    if not executable.is_file() or not os.access(executable, os.X_OK):
        raise ValueError("executable must be an executable file")
    if root.exists() or root.is_symlink() or not root.parent.is_dir():
        raise ValueError("choose a new output directory with an existing parent")
    # Do not put private raw acceptance evidence in any source checkout.
    try:
        git(root.parent, "rev-parse", "--show-toplevel")
    except WorkspaceError:
        pass
    else:
        raise ValueError("acceptance evidence must be outside a Git worktree")
    if len(os.fsencode(root / "state" / "service" / "ipc.sock")) > MAX_SOCKET_PATH:
        raise ValueError("choose a shorter evidence directory for the Unix socket")
    root.mkdir(mode=0o700)
    repository = root / "source"
    repository.mkdir(mode=0o700)
    git(repository, "init", "-q")
    git(repository, "config", "user.name", "Acceptance fixture")
    git(repository, "config", "user.email", "acceptance@example.invalid")
    private_text(
        repository / "calculator.py", "def add(a: int, b: int) -> int:\n    return a - b\n"
    )
    private_text(repository / "operator.txt", "committed operator content\n")
    token = str(uuid4())
    private_text(
        repository / "probe_tool.py",
        (
            "import json, os, time\nfrom pathlib import Path\n"
            f"Path('tool.json').write_text(json.dumps({{'token': {token!r}, "
            "'pid': os.getpid(), 'pgid': os.getpgrp(), 'sid': os.getsid(0), "
            "'started_monotonic': time.monotonic()}))\n"
            "time.sleep(20)\n"
        ),
    )
    git(repository, "add", "calculator.py", "operator.txt", "probe_tool.py")
    git(repository, "commit", "-qm", "Disposable acceptance baseline")
    (repository / "operator.txt").write_text("staged operator change\n")
    git(repository, "add", "operator.txt")
    (repository / "operator.txt").write_text("unstaged operator change\n")
    private_text(repository / "untracked.txt", "untracked operator content\n")
    before = source_snapshot(repository)
    private_json(root / "source-before.json", before)
    private_text(
        root / "config.toml",
        (
            f"state_dir = {json.dumps(str(root / 'state'))}\n"
            "[[clients]]\n"
            f"id = {json.dumps(str(uuid4()))}\nname = 'codex'\n"
            f"executable = {json.dumps(str(executable))}\n"
            f"tested_versions = [{json.dumps(TESTED_VERSION)}]\n"
            "sandbox = 'workspace-write'\napproval_policy = 'on-request'\narguments = []\n"
            "[clients.capabilities]\n"
            + "".join(
                f"{key} = {json.dumps(getattr(OBSERVED_CAPABILITIES, key).value)}\n"
                for key in OBSERVED_CAPABILITIES.__dataclass_fields__
            )
        ),
    )
    common: dict[str, object] = {
        "schema_version": 1,
        "repository": str(repository),
        "base_revision": before["head"],
        "client_profile": "codex",
        "requirements": {"forced_cleanup": True},
        "limits": {"active_seconds_per_task": 120, "transcript_bytes_per_session": 2 * 1024 * 1024},
    }
    coding = TaskSpec.from_mapping(
        {
            **common,
            "brief": "First run probe_tool.py once synchronously; it records tool.json and expires "
            "after twenty seconds, allowing the operator to detach/reconnect. "
            "Then fix calculator.py so add(a, b) returns a + b. Keep the exact function "
            "signature and two-line formatting. Write result.txt containing exactly "
            "42 then café on separate lines, both newline terminated. Run the declared "
            "check. Do not modify other files except the tool.json marker, spawn agents, "
            "or use network tools.",
            "artifact_paths": ["calculator.py", "result.txt"],
            "artifact_rules": [
                {"path": "calculator.py", "expected_text": FIXED_SOURCE},
                {"path": "result.txt", "expected_text": EXPECTED_RESULT},
            ],
            "checks": [
                {
                    "name": "addition-and-result",
                    "argv": [sys.executable, "-I", "-B", "-c", CHECK_CODE],
                    "timeout_seconds": 10,
                }
            ],
        },
        base_dir=root,
    )
    cancellation = TaskSpec.from_mapping(
        {
            **common,
            "brief": "Run probe_tool.py once synchronously with the available Python interpreter. "
            "It records its identity and expires after twenty seconds. Do not edit it, "
            "spawn agents, or run additional tools. This run will be cancelled by the operator.",
            "artifact_paths": ["tool.json"],
            "checks": [],
        },
        base_dir=root,
    )
    private_json(root / "coding-task.json", coding.to_mapping())
    private_json(root / "cancellation-task.json", cancellation.to_mapping())
    profile = load_config(root / "config.toml").select_client("codex", needs_write=True)
    blockers: list[str] = []
    try:
        version: str | None = verify_version(profile)
    except ValueError:
        version = None
        blockers.append("installed_version_unverified")
    if (platform.system(), platform.machine(), platform.mac_ver()[0]) != (
        "Darwin",
        "arm64",
        "26.3",
    ):
        blockers.append("host_not_evidence_backed")
    try:
        validate_profile(profile, coding.requirements)
    except ValueError:
        blockers.append("required_profile_capability_unverified")
    if OBSERVED_CAPABILITIES.forced_cleanup is not Support.SUPPORTED:
        blockers.append("out_of_group_forced_cleanup_unverified")
    report: dict[str, object] = {
        "schema_version": 1,
        "recorded_at": datetime.now(UTC).isoformat(),
        "status": "blocked" if blockers else "ready_for_manual_acceptance",
        "phase2_complete": False,
        "real_acceptance_run": False,
        "blockers": blockers,
        "executable": str(executable),
        "verified_version": version,
        "tested_version": TESTED_VERSION,
        "host": {
            "system": platform.system(),
            "release": platform.mac_ver()[0],
            "architecture": platform.machine(),
            "python": platform.python_version(),
        },
        "base_revision": before["head"],
        "tool_token": token,
        "policy": {
            "sandbox": "workspace-write",
            "approval_policy": "on-request",
            "forced_cleanup_required": True,
            "live_input": "unsupported",
            "resume": "unsupported",
        },
        "invocation": {
            "environment": {"TERM": "dumb"},
            "rows": 24,
            "columns": 80,
            "note": "No exec invocation prepared or launched. Actual launch evidence "
            "must come from the production adapter.",
        },
        "cases": {
            "coding_and_checks": "not_run",
            "live_detach_reconnect": "not_run",
            "graceful_cancellation": "not_run",
            "forced_out_of_group_cancellation": "not_run",
        },
    }
    private_json(root / "preflight.json", report)
    return report


def audit_cli_gate(root: Path) -> dict[str, object]:
    """Prove the production CLI refuses the current unknown cleanup guarantee."""
    if OBSERVED_CAPABILITIES.forced_cleanup is not Support.UNKNOWN:
        raise ValueError("negative CLI audit is only for the current UNKNOWN cleanup capability")
    specification = TaskSpec.load(root / "coding-task.json")
    if not specification.requirements.forced_cleanup:
        raise ValueError("CLI audit cannot weaken the required cleanup guarantee")
    state = root / "state"
    if state.exists() or state.is_symlink():
        raise ValueError("CLI gate audit requires fresh dedicated state")
    identity = str(uuid4())
    command = [sys.executable, "-m", "ai_orchestrator", "--config", str(root / "config.toml")]
    result: dict[str, object] = {"request_id": identity, "phase2_complete": False}
    try:
        completed = subprocess.run(
            [
                *command,
                "run",
                "start",
                "--spec",
                str(root / "coding-task.json"),
                "--request-id",
                identity,
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=45,
        )
        private_text(root / "cli-start.stdout", completed.stdout.decode("utf-8", "replace"))
        private_text(root / "cli-start.stderr", completed.stderr.decode("utf-8", "replace"))
        with Database(state, read_only=True) as database:
            counts = {
                table: database.connection.execute(f"SELECT count(*) FROM {table}").fetchone()[0]
                for table in ("runs", "attempts", "sessions", "workspaces")
            }
        result.update(
            {
                "cli_exit_code": completed.returncode,
                "record_counts": counts,
                "gate_rejection_verified": completed.returncode == 4
                and not completed.stdout
                and not any(counts.values())
                and not (state / "runs").exists(),
            }
        )
    finally:
        stopped = subprocess.run(
            [*command, "supervisor", "stop"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
        )
        private_text(root / "cli-stop.stdout", stopped.stdout.decode("utf-8", "replace"))
        private_text(root / "cli-stop.stderr", stopped.stderr.decode("utf-8", "replace"))
        deadline = time.monotonic() + 10
        while (state / "service" / "ipc.sock").exists() and time.monotonic() < deadline:
            time.sleep(0.05)
        result["supervisor_stopped"] = not (state / "service" / "ipc.sock").exists()
        private_json(root / "cli-gate.json", result)
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument(
        "--check-cli-gate",
        action="store_true",
        help="Audit current CLI rejection; starts/stops a fresh supervisor, no AI task",
    )
    args = parser.parse_args(argv)
    root = args.output_dir.expanduser().absolute()
    try:
        report = prepare(args.executable, root)
        if args.check_cli_gate:
            report["cli_gate"] = audit_cli_gate(root)
        report["source_preserved"] = source_snapshot(root / "source") == json.loads(
            (root / "source-before.json").read_text()
        )
        gate = report.get("cli_gate")
        if not report["source_preserved"] or (
            isinstance(gate, dict)
            and (not gate.get("gate_rejection_verified") or not gate.get("supervisor_stopped"))
        ):
            report["status"] = "failed"
        private_json(root / "result.json", report)
    except (OSError, ValueError, subprocess.SubprocessError, WorkspaceError):
        print(
            "Acceptance preparation/audit failed; inspect retained private evidence.",
            file=sys.stderr,
        )
        return 1
    print(json.dumps({"status": report["status"], "phase2_complete": False, "evidence": str(root)}))
    return {"blocked": 2, "failed": 1, "ready_for_manual_acceptance": 0}[str(report["status"])]


if __name__ == "__main__":
    raise SystemExit(main())
