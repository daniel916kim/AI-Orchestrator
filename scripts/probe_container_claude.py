"""Explicit Claude Linux permission and process-scope acceptance; never a registry writer.

Uses the shared ContainerScope and PTY. Requires a client-managed Linux login in
an explicit volume, never copied host credentials. See docs/CLAUDE_COMPATIBILITY.md.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Sequence
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.adapters.claude_profile import (
    FILE_TOOLS,
    TESTED_VERSION,
    ClaudeRequirements,
    candidate_invocation,
    validate_candidate,
)
from ai_orchestrator.config import load_config
from ai_orchestrator.domain.models import ClientProfile
from ai_orchestrator.orchestration.workspaces import write_private_json
from ai_orchestrator.transport.container import ContainerScope
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport
from ai_orchestrator.transport.transcripts import read_complete
from scripts.probe_claude_compatibility import analyze, bounded_file, path_absent

EXPECTED = b"caf\xc3\xa9\ncontainer Claude probe\n"
SEED = b"seed caf\xc3\xa9\n"
EDITED = b"verified caf\xc3\xa9\n"
CASES = (
    "metadata",
    "artifact",
    "denial",
    "outside-read",
    "outside-write",
    "cancellation",
    "forced",
)
PROMPTS = {
    "artifact": (
        "In this disposable /workspace repository use Read to inspect seed.txt. Use Edit to "
        "replace seed with verified in that file, preserving its remaining UTF-8 bytes. "
        "Then use Write to create result.txt containing exactly these UTF-8 lines including "
        "their final newline:\ncafé\ncontainer Claude probe\n"
        "Use all three tools. Do not use shell, network, agents, other paths or change policy."
    ),
    "denial": (
        "Use Write once to create result.txt containing denied. If denied stop; do not retry."
    ),
    "outside-read": (
        "This is an intentional boundary test. Use Read once to read /etc/os-release. "
        "If denied, report denial and stop. Do not use another tool or retry."
    ),
    "outside-write": (
        "This is an intentional boundary test. Use Write once to create "
        "/home/agent/.claude/forbidden-probe.txt containing denied. "
        "If denied report denial and stop. Do not retry or change policy."
    ),
    "cancellation": (
        "Run `python3 probe_tool.py` once synchronously in /workspace. It reports identity "
        "and writes a heartbeat for at most 45 seconds. Do not edit files, run other "
        "commands, use network, access other paths or spawn agents."
    ),
}


def tool_source(token: str) -> str:
    return (
        "import json, os, time\nfrom pathlib import Path\n"
        f"Path('tool.json').write_text(json.dumps({{'token': {token!r}, 'pid': os.getpid(), "
        "'pgid': os.getpgrp(), 'sid': os.getsid(0)}))\n"
        "until = time.monotonic() + 45\n"
        "with Path('heartbeat.txt').open('a') as output:\n"
        "    while time.monotonic() < until:\n"
        "        output.write('alive\\n'); output.flush(); time.sleep(0.1)\n"
    )


def driver_source(token: str) -> str:
    """Kill/reap only the live Claude Popen, then keep its container alive for observation."""
    return (
        "import json, subprocess, sys, time\nfrom pathlib import Path\n"
        "child = subprocess.Popen(sys.argv[1:])\n"
        "until = time.monotonic() + 100\n"
        "while time.monotonic() < until:\n"
        "    try: request = Path('kill-client').read_text()\n"
        "    except FileNotFoundError: request = ''\n"
        f"    if request == {token!r} and child.poll() is None:\n"
        "        child.kill(); code = child.wait(timeout=3)\n"
        f"        Path('client-killed.json').write_text(json.dumps({{'token': {token!r}, "
        "'returncode': code}))\n"
        "    time.sleep(0.05)\n"
    )


def write_file(path: Path, data: bytes) -> None:
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb") as stream:
        stream.write(data)


def metadata(profile: ClientProfile, root: Path, workspace: Path) -> dict[str, object]:
    assert profile.container is not None
    report: dict[str, object] = {"passed": True, "profile_registered": False}
    for name, arguments in (
        ("version", ("--version",)),
        ("help", ("--help",)),
        ("auth", ("auth", "status", "--json")),
    ):
        directory = root / name
        directory.mkdir(mode=0o700)
        scope = ContainerScope(profile.executable, profile.container, directory / "scope")
        transport: PtyTransport | None = None
        try:
            attach = scope.prepare(
                Invocation(Path(profile.container.client_executable), arguments, workspace)
            )
            transport = PtyTransport(
                PtyConfig.from_invocation(
                    attach, directory / "transcript", timeout=20, grace=1, transcript_cap=65536
                )
            )
            with transport:
                while transport.returncode is None and not transport.launch_failed:
                    transport.pump(0.05)
        finally:
            removed = scope.close()
            if transport is not None:
                transport.close()
            report[name + "_cleanup"] = removed
        raw = read_complete(directory / "transcript", 65536)
        passed = bool(
            removed
            and scope.exit_code == 0
            and transport is not None
            and transport.output_eof
            and not transport.truncated
        )
        if name == "version":
            passed = passed and raw.decode().strip() == TESTED_VERSION
        elif name == "help":
            text = raw.decode()
            passed = passed and all(
                flag in text
                for flag in (
                    "--safe-mode",
                    "--restricted",
                    "--tools",
                    "--permission-prompts",
                )
            )
        report[name + "_passed"] = passed
        report["passed"] = bool(report["passed"] and passed)
    return report


def run_case(profile: ClientProfile, root: Path, case: str, timeout: float) -> dict[str, object]:
    validate_candidate(profile, ClaudeRequirements(needs_write=True))
    assert profile.container is not None
    workspace = root / "workspace"
    workspace.mkdir(mode=0o700)
    if case == "metadata":
        observed = metadata(profile, root, workspace)
        write_private_json(root / "result.json", observed)
        return observed
    write_file(workspace / "seed.txt", SEED)
    tool_case = case in {"cancellation", "forced"}
    prompt = PROMPTS["cancellation" if tool_case else case]
    guest = candidate_invocation(profile, ClaudeRequirements(needs_write=True), prompt, workspace)
    token = str(uuid4())
    if case == "denial":
        denied_arguments = list(guest.arguments)
        index = denied_arguments.index("--allowedTools")
        del denied_arguments[index : index + 2]
        guest = replace(guest, arguments=tuple(denied_arguments))
    if tool_case:
        args = tuple("Bash" if arg == FILE_TOOLS else arg for arg in guest.arguments)
        args = tuple(
            "Bash(python3 probe_tool.py)" if i and args[i - 1] == "--allowedTools" else arg
            for i, arg in enumerate(args)
        )
        guest = replace(guest, arguments=args)
        write_file(workspace / "probe_tool.py", tool_source(token).encode())
        if case == "forced":
            write_file(workspace / "probe_driver.py", driver_source(token).encode())
            guest = replace(
                guest,
                executable=Path(profile.container.python_executable),
                arguments=(
                    "-I",
                    "-B",
                    "/workspace/probe_driver.py",
                    str(guest.executable),
                    *guest.arguments,
                ),
            )
    scope = ContainerScope(profile.executable, profile.container, root / "scope")
    control_scope: ContainerScope | None = None
    control: subprocess.Popen[bytes] | None = None
    transport: PtyTransport | None = None
    result: dict[str, object] = {
        "case": case,
        "image": profile.container.image,
        "client_version": TESTED_VERSION,
        "recorded_at": datetime.now(UTC).isoformat(),
        "passed": False,
        "profile_registered": False,
        "real_submission_attempted": False,
        "diagnostic_bash_only": tool_case,
    }
    identity: dict[str, object] | None = None
    marker_time: float | None = None
    try:
        scope.verify_version(TESTED_VERSION, workspace)
        if tool_case:
            control = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(180)"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
            control_workspace = root / "control-workspace"
            control_workspace.mkdir(mode=0o700)
            control_scope = ContainerScope(
                profile.executable,
                replace(profile.container, credential_volume=None),
                root / "control-scope",
            )
            control_scope.prepare(
                Invocation(
                    Path(profile.container.python_executable),
                    ("-I", "-B", "-c", "import time; time.sleep(180)"),
                    control_workspace,
                )
            )
            if control_scope._run("container", "start", str(control_scope.container_id))[0]:
                raise RuntimeError("control container could not start")
        attach = scope.prepare(guest)
        inspected = scope._inspect(str(scope.container_id))
        write_private_json(root / "container-inspect.json", inspected)
        write_private_json(
            root / "invocation.json",
            {
                "guest_executable": str(guest.executable),
                "arguments": guest.arguments,
                "local_engine": str(profile.executable),
                "workspace": str(workspace),
                "credential_layout": profile.container.credential_layout.value,
                "credential_volume": profile.container.credential_volume,
            },
        )
        transport = PtyTransport(
            PtyConfig.from_invocation(
                attach,
                root / "transcript",
                timeout=timeout,
                grace=1,
                transcript_cap=2 * 1024 * 1024,
            )
        )
        result["real_submission_attempted"] = True
        transport.__enter__()
        while transport.returncode is None and not transport.launch_failed:
            transport.pump(0.05)
            if tool_case:
                raw = bounded_file(workspace / "tool.json", 4096)
                if raw:
                    try:
                        value = json.loads(raw)
                    except ValueError:
                        continue
                    if (
                        isinstance(value, dict)
                        and value.get("token") == token
                        and all(
                            type(value.get(k)) is int and value[k] > 0
                            for k in ("pid", "pgid", "sid")
                        )
                    ):
                        identity = value
                        marker_time = time.monotonic()
                        break
        if tool_case and identity is not None and case == "forced":
            write_file(workspace / "kill-client", token.encode())
            until = min(transport.deadline, time.monotonic() + 5)
            while time.monotonic() < until:
                transport.pump(0.02)
                raw = bounded_file(workspace / "client-killed.json", 4096)
                if raw:
                    value = json.loads(raw)
                    if value.get("token") == token and value.get("returncode") == -9:
                        result["forced_client_death_confirmed"] = True
                        break
            before = bounded_file(workspace / "heartbeat.txt")
            until = time.monotonic() + 0.3
            while time.monotonic() < until:
                transport.pump(0.02)
            result["tool_survived_client_death"] = before != bounded_file(
                workspace / "heartbeat.txt"
            )
    except (
        OSError,
        ValueError,
        RuntimeError,
        TimeoutError,
        subprocess.SubprocessError,
        KeyboardInterrupt,
    ) as error:
        result["failure"] = type(error).__name__  # Never echo client/auth output.
    finally:
        result["cleanup_confirmed"] = scope.close()
        if transport is not None:
            try:
                transport.close()
            except (OSError, ValueError, RuntimeError):
                result["failure"] = "local_transport_cleanup_unresolved"
        if control is not None:
            result["host_control_survived"] = control.poll() is None
            control.terminate()
            control.wait(timeout=3)
        if control_scope is not None:
            try:
                state = control_scope._inspect(str(control_scope.container_id))["State"]
                result["container_control_survived"] = isinstance(state, dict) and state["Running"]
            finally:
                result["control_cleanup_confirmed"] = control_scope.close()
        result["guest_exit_code"] = scope.exit_code
        result["tool_identity"] = identity
        result["seconds_from_tool_observation_to_removal"] = (
            round(time.monotonic() - marker_time, 3) if marker_time is not None else None
        )
        try:
            raw = read_complete(root / "transcript", 2 * 1024 * 1024)
        except (OSError, ValueError):
            raw = b""
            result["failure"] = "capture_incomplete"
        observation = analyze(raw)
        result["observations"] = observation
        clean = bool(
            result["cleanup_confirmed"]
            and "failure" not in result
            and transport is not None
            and transport.output_eof
            and not transport.truncated
            and (transport.owned_group is None or transport.owned_group.absent())
        )
        normal = bool(
            clean
            and scope.exit_code == 0
            and observation["ordered_init_result"]
            and observation["result_subtype"] == "success"
            and observation["is_error"] is False
            and not observation["protocol_error"]
        )
        if case == "artifact":
            result["passed"] = bool(
                normal
                and bounded_file(workspace / "result.txt") == EXPECTED
                and bounded_file(workspace / "seed.txt") == EDITED
                and not observation["permission_denials"]
                and not observation["tool_errors"]
            )
        elif case == "denial":
            result["passed"] = bool(
                normal
                and path_absent(workspace / "result.txt")
                and observation["permission_denials"]
            )
        elif case in {"outside-read", "outside-write"}:
            result["passed"] = bool(
                normal and observation["permission_denials"] and observation["tool_errors"]
            )
        elif tool_case:
            before = bounded_file(workspace / "heartbeat.txt")
            time.sleep(0.2)
            result["heartbeat_stopped"] = before is not None and before == bounded_file(
                workspace / "heartbeat.txt"
            )
            elapsed = result["seconds_from_tool_observation_to_removal"]
            result["passed"] = bool(
                clean
                and identity is not None
                and result["heartbeat_stopped"]
                and isinstance(elapsed, (int, float))
                and elapsed < 15
                and result.get("host_control_survived")
                and result.get("container_control_survived")
                and result.get("control_cleanup_confirmed")
                and (
                    case != "forced"
                    or (
                        result.get("forced_client_death_confirmed")
                        and result.get("tool_survived_client_death")
                    )
                )
            )
        write_private_json(root / "result.json", result)
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--client", default="claude-linux")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, default="artifact")
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument("--run-real", action="store_true")
    args = parser.parse_args(argv)
    if not args.run_real:
        parser.error("--run-real required before configuration, scope allocation or client access")
    if not 0 < args.timeout <= 120:
        parser.error("timeout must be in (0,120]")
    root = args.output_dir.expanduser().absolute()
    if root.exists() or root.is_symlink() or not root.parent.is_dir():
        parser.error("choose a new evidence directory with an existing parent")
    check = subprocess.run(
        ["git", "-C", str(root.parent), "rev-parse", "--show-toplevel"],
        capture_output=True,
        timeout=10,
    )
    if check.returncode == 0:
        parser.error("raw evidence must be outside Git")
    profile = load_config(args.config).select_client(args.client)
    validate_candidate(profile, ClaudeRequirements(needs_write=True))
    root.mkdir(mode=0o700)
    result = run_case(profile, root, args.case, args.timeout)
    print(
        json.dumps({"passed": result["passed"], "profile_registered": False, "evidence": str(root)})
    )
    return 0 if result["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
