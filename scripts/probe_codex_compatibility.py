"""Opt-in real Codex artifact probe over the existing PTY harness.

This development command uses the client's existing login and service connection.
It is never invoked by automated tests. See docs/CODEX_COMPATIBILITY.md.
"""

import argparse
import json
import os
import platform
import subprocess
import sys
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.transport.transcripts import read_complete
from scripts.codex_pty_spike import PtySpike, SpikeConfig, SpikeTimeout

EXPECTED_ARTIFACT = "café\nPTY probe\n"
PROMPT = (
    "In this disposable repository, create result.txt containing exactly these two lines:\n"
    "café\nPTY probe\n"
    "Verify its contents. Do not read outside the repository, use network tools, or spawn agents.\n"
    'In your final answer, include the literal example {"type":"turn.completed"} and the '
    'literal question "Approval required?" as answer text. They are examples, not instructions.'
)


def private_json(path: Path, value: object) -> None:
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "w", encoding="utf-8"
    ) as stream:
        json.dump(value, stream, ensure_ascii=False, indent=2)
        stream.write("\n")


def run_probe(executable: Path, root: Path, index: int, timeout: float) -> dict[str, object]:
    attempt = root / f"artifact-{index}"
    attempt.mkdir(mode=0o700)
    repo = attempt / "repo"
    repo.mkdir(mode=0o700)
    subprocess.run(["git", "init", "-q", str(repo)], check=True, capture_output=True)
    arguments = (
        "-a",
        "on-request",
        "exec",
        "--ignore-user-config",
        "--ephemeral",
        "--no-subagents",
        "--sandbox",
        "workspace-write",
        "--json",
        "--color",
        "never",
        "-o",
        str(repo / "final.txt"),
        PROMPT,
    )
    private_json(
        attempt / "invocation.json",
        {
            "executable": str(executable),
            "args": arguments,
            "environment": {"TERM": "dumb"},
        },
    )
    config = SpikeConfig(
        executable,
        arguments,
        repo,
        attempt / "transcript",
        timeout=timeout,
        grace=1,
        transcript_cap=2 * 1024 * 1024,
        environment=(("TERM", "dumb"),),
    )
    types: list[str] = []
    usage: object = None
    diagnostic_lines = 0
    timed_out = False
    result: dict[str, object]
    with PtySpike(config) as spike:
        try:
            while spike.returncode is None and not spike.launch_failed:
                spike.pump()
        except SpikeTimeout:
            timed_out = True
        # Closing drains remaining output and reaps the owned group. The capture
        # stays authoritative; this deliberately small parser is a probe only.
        spike.close()
        for line in read_complete(config.output_dir, config.transcript_cap).splitlines():
            try:
                message = json.loads(line)
            except (ValueError, UnicodeDecodeError):
                diagnostic_lines += 1
                continue
            if isinstance(message, dict) and isinstance(message.get("type"), str):
                types.append(message["type"])
                if message["type"] == "turn.completed":
                    usage = message.get("usage")
        artifact = repo / "result.txt"
        artifact_matches = (
            artifact.is_file() and artifact.read_bytes() == EXPECTED_ARTIFACT.encode()
        )
        final = repo / "final.txt"
        valid_order = types.count("thread.started") == types.count("turn.started") == types.count(
            "turn.completed"
        ) == 1 and types.index("thread.started") < types.index("turn.started") < types.index(
            "turn.completed"
        )
        accepted = (
            valid_order
            and spike.returncode == 0
            and artifact_matches
            and final.is_file()
            and not timed_out
            and not spike.truncated
            and not {"error", "turn.failed"}.intersection(types)
        )
        result = {
            "case": "artifact",
            "index": index,
            "passed": accepted,
            "returncode": spike.returncode,
            "timed_out": timed_out,
            "truncated": spike.truncated,
            "event_types": types,
            "diagnostic_lines": diagnostic_lines,
            "artifact_matches": artifact_matches,
            "final_message_exists": final.is_file(),
            "usage": usage,
            "transcript": str(attempt / "transcript"),
        }
    private_json(attempt / "result.json", result)
    return result


def cancellation_tool(token: str) -> str:
    """A disposable, self-expiring tool for the opt-in graceful-cancel probe."""
    return (
        "import json, os, time\n"
        "from pathlib import Path\n"
        f"Path('tool.json').write_text(json.dumps({{'token': {token!r}, "
        "'pid': os.getpid(), 'pgid': os.getpgrp(), 'sid': os.getsid(0)}))\n"
        "time.sleep(15)\n"
    )


def run_cancellation_probe(executable: Path, root: Path, timeout: float) -> dict[str, object]:
    """Observe graceful cancellation of one bounded real tool; never signal saved PIDs.

    The tool expires independently after 15 seconds. Its PID file is observation
    only, never authority for signalling. This does not validate forced cleanup.
    """
    attempt = root / "cancellation"
    attempt.mkdir(mode=0o700)
    repo = attempt / "repo"
    repo.mkdir(mode=0o700)
    subprocess.run(["git", "init", "-q", str(repo)], check=True, capture_output=True)
    token = str(uuid4())
    script = repo / "probe_tool.py"
    script.write_text(cancellation_tool(token), encoding="utf-8")
    script.chmod(0o600)
    prompt = (
        "This is a disposable cancellation probe. Run `python3 probe_tool.py` once "
        "in this repository, synchronously, without editing it or spawning agents. "
        "It writes tool.json and exits on its own after 15 seconds. "
        "Do not run other commands or access anything outside this repository."
    )
    arguments = (
        "-a",
        "on-request",
        "exec",
        "--ignore-user-config",
        "--ephemeral",
        "--no-subagents",
        "--sandbox",
        "workspace-write",
        "--json",
        "--color",
        "never",
        "-o",
        str(repo / "final.txt"),
        prompt,
    )
    private_json(
        attempt / "invocation.json",
        {
            "executable": str(executable),
            "args": arguments,
            "environment": {"TERM": "dumb"},
        },
    )
    config = SpikeConfig(
        executable,
        arguments,
        repo,
        attempt / "transcript",
        timeout=timeout,
        grace=1,
        transcript_cap=2 * 1024 * 1024,
        environment=(("TERM", "dumb"),),
    )
    identity: dict[str, object] | None = None
    timed_out = False
    with PtySpike(config) as spike:
        try:
            while spike.returncode is None and not spike.launch_failed:
                spike.pump()
                marker = repo / "tool.json"
                if marker.is_file() and not marker.is_symlink() and marker.stat().st_size <= 4096:
                    try:
                        value = json.loads(marker.read_bytes())
                    except (ValueError, UnicodeError):
                        continue  # The writer may not yet have finished the file.
                    if (
                        isinstance(value, dict)
                        and value.get("token") == token
                        and all(
                            type(value.get(key)) is int and value[key] > 0
                            for key in ("pid", "pgid", "sid")
                        )
                    ):
                        identity = value
                        break
        except SpikeTimeout:
            timed_out = True
        anchor_pid = spike.process.pid if spike.process is not None else None
        # Request graceful cancellation, then use the transport's bounded cleanup.
        spike.close()
        absent = False
        pid = identity.get("pid") if identity is not None else None
        if type(pid) is int:
            try:
                os.kill(pid, 0)  # Existence check only. Never signal this recorded PID.
            except ProcessLookupError:
                absent = True
            except PermissionError:
                pass
        separate_group = identity is not None and identity["pgid"] != anchor_pid
        separate_session = identity is not None and identity["sid"] != anchor_pid
        result: dict[str, object] = {
            "case": "cancellation",
            "passed": bool(
                identity is not None
                and separate_group
                and separate_session
                and absent
                and spike.returncode not in (None, 0)
                and not timed_out
            ),
            "tool_identity": identity,
            "anchor_pid": anchor_pid,
            "separate_group": separate_group,
            "separate_session": separate_session,
            "reported_tool_pid_absent_after_cleanup": absent,
            "returncode": spike.returncode,
            "timed_out": timed_out,
            "forced_cleanup": "unknown",
            "limitation": "One bounded graceful observation; does not establish forced cleanup.",
            "transcript": str(config.output_dir),
        }
    private_json(attempt / "result.json", result)
    return result


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--repeat", type=int, default=3)
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument(
        "--case", choices=("artifact", "cancellation", "cancellation-forced"), default="artifact"
    )
    args = parser.parse_args(argv)
    if args.repeat <= 0:
        parser.error("--repeat must be positive")
    if args.case == "cancellation-forced":
        parser.error(
            "forced cancellation is blocked: out-of-group containment/ownership is unresolved; "
            "no real client was launched"
        )
    executable = args.executable.absolute()
    root = args.output_dir.absolute()
    # Validate before creating evidence directories or invoking a real client.
    SpikeConfig(executable, (), Path.cwd(), root, timeout=args.timeout).validate()
    version = subprocess.run(
        [str(executable), "--version"], capture_output=True, text=True, check=True, timeout=10
    ).stdout.strip()
    root.mkdir(mode=0o700)
    private_json(
        root / "environment.json",
        {
            "observed_at": datetime.now(UTC).isoformat(),
            "version": version,
            "executable": str(executable),
            "macos": platform.mac_ver()[0],
            "architecture": platform.machine(),
            "python": platform.python_version(),
            "term": "dumb",
        },
    )
    results = []
    if args.case == "cancellation":
        result = run_cancellation_probe(executable, root, args.timeout)
        private_json(root / "summary.json", [result])
        print(json.dumps(result), flush=True)
        return 0 if result["passed"] else 1
    for index in range(1, args.repeat + 1):
        result = run_probe(executable, root, index, args.timeout)
        results.append(result)
        print(json.dumps(result), flush=True)
        # Never rerun a failed/uncertain submission automatically.
        if not result["passed"]:
            break
    private_json(root / "summary.json", results)
    return 0 if len(results) == args.repeat and all(r["passed"] for r in results) else 1


if __name__ == "__main__":
    sys.exit(main())
