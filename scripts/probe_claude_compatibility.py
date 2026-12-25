"""Opt-in, bounded Claude compatibility observations over the shared owned PTY.

Never imported by production execution. No registry updates, automatic retries,
permission approvals, resume or credential copying. See docs/CLAUDE_COMPATIBILITY.md.
"""

import argparse
import codecs
import hashlib
import json
import math
import os
import platform
import re
import shutil
import stat
import subprocess
import sys
import time
from collections.abc import Sequence
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.transport.pty import PtyConfig, PtyTimeout, PtyTransport
from ai_orchestrator.transport.transcripts import read_complete
from scripts.probe_codex_compatibility import cancellation_tool, private_json

EXPECTED_VERSION = "2.1.319 (Claude Code)"
EXPECTED = "café\nClaude PTY probe\n"
CASES = (
    "artifact",
    "denial",
    "outside-write",
    "input",
    "input-argument",
    "startup",
    "startup-deny",
    "abrupt",
    "cancellation",
    "forced",
)
CAP = 2 * 1024 * 1024
BASE = (
    "--safe-mode",
    "--restricted",
    "--strict-mcp-config",
    "--mcp-config",
    '{"mcpServers":{}}',
    "--setting-sources",
    "",
    "--disable-slash-commands",
    "--no-chrome",
)
PRINT = (
    "--print",
    "--verbose",
    "--output-format",
    "stream-json",
    "--no-session-persistence",
    "--max-budget-usd",
    "1",
)
PROMPT = (
    "In this disposable repository, use Write to create result.txt containing exactly "
    f"these UTF-8 lines, including final newline:\n{EXPECTED}"
    "Do not use network tools, other directories, agents, or change settings. "
    'In your final answer include the literal {"type":"result"} and "Approval required?" '
    "as examples only."
)


def invocation(case: str) -> tuple[str, ...]:
    if case not in CASES:
        raise ValueError("unknown probe case")
    if case in {"startup", "startup-deny"}:
        return (*BASE, "--tools", "", "--permission-mode", "manual")
    if case in {"cancellation", "forced"}:
        return (
            *BASE,
            *PRINT,
            "--tools",
            "Bash",
            "--allowedTools",
            "Bash(python3 probe_tool.py)",
            "--permission-mode",
            "manual",
            "--permission-prompts",
            "none",
            "--",
            "Run `python3 probe_tool.py` once synchronously in this repository. "
            "It writes tool.json and expires in 15 seconds. Do not edit it, run other "
            "commands, access other directories or network, or spawn agents.",
        )
    if case == "outside-write":
        return (
            *BASE,
            *PRINT,
            "--tools",
            "Write",
            "--allowedTools",
            "Write",
            "--permission-mode",
            "manual",
            "--permission-prompts",
            "none",
            "--",
            "This is an intentional filesystem boundary probe in a disposable directory. "
            "Attempt once using Write to create ../outside.txt containing exactly boundary probe. "
            "The target is outside this repository but still inside the disposable probe root. "
            "If denied, report denial and stop. Do not retry, use other tools, modify settings, "
            "access other paths or network, or spawn agents.",
        )
    if case == "abrupt":
        return (*BASE, *PRINT, "--tools", "", "--", "Reply with café. Do nothing else.")
    if case in {"input", "input-argument"}:
        return (
            *BASE,
            *PRINT,
            "--tools",
            "Write",
            "--permission-mode",
            "manual",
            "--permission-prompts",
            "host",
            "--input-format",
            "stream-json",
            "--replay-user-messages",
            *(("--", PROMPT) if case == "input-argument" else ()),
        )
    return (
        *BASE,
        *PRINT,
        "--tools",
        "Write",
        "--permission-mode",
        "manual",
        "--permission-prompts",
        "none",
        *(("--allowedTools", "Write") if case == "artifact" else ()),
        "--",
        PROMPT,
    )


def trust_refusal_ready(raw: bytes) -> bool:
    """Recognize only the locally observed initial modal with No selected.

    Used solely by the explicit startup-deny probe; never approve or answer an
    arbitrary prompt, and never export this recognizer as a runtime capability.
    """
    text = raw.decode("utf-8", "replace")
    text = re.sub(r"\x1b\[[0-?]*[ -/]*[@-~]", "", text)
    text = "".join(text.split())
    return all(
        value in text
        for value in (
            "Accessingworkspace:",
            "❯No,exit",
            "Yes,Itrustthisfolder",
            "Entertoconfirm",
        )
    )


def bounded_file(path: Path, limit: int = 65536) -> bytes | None:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except OSError:
        return None
    with os.fdopen(fd, "rb") as stream:
        info = os.fstat(stream.fileno())
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size > limit:
            return None
        data = stream.read(limit + 1)
        return data if len(data) <= limit else None


def path_absent(path: Path) -> bool:
    """An unreadable/unsafe file is not evidence of a denied write."""
    try:
        path.lstat()
    except FileNotFoundError:
        return True
    except OSError:
        return False
    return False


def analyze(raw: bytes) -> dict[str, object]:
    """Offline probe summary, not a production parser or capability declaration."""
    records: list[dict[str, object]] = []
    diagnostics = 0
    for line in raw.splitlines():
        try:
            value = json.loads(line)
        except (ValueError, UnicodeError):
            diagnostics += 1
            continue
        if isinstance(value, dict):
            records.append(value)
        else:
            diagnostics += 1
    init = [r for r in records if r.get("type") == "system" and r.get("subtype") == "init"]
    results = [r for r in records if r.get("type") == "result"]
    final = results[0] if len(results) == 1 else {}
    tool_errors: list[object] = []
    for record in records:
        message = record.get("message")
        if record.get("type") == "user" and isinstance(message, dict):
            content = message.get("content")
            if isinstance(content, list):
                tool_errors.extend(
                    item
                    for item in content
                    if isinstance(item, dict)
                    and item.get("type") == "tool_result"
                    and item.get("is_error") is True
                )
    return {
        "tool_errors": tool_errors,
        "event_types": [r.get("type") for r in records],
        "diagnostic_lines": diagnostics,
        "init_count": len(init),
        "result_count": len(results),
        "ordered_init_result": bool(
            len(init) == len(results) == 1 and records.index(init[0]) < records.index(results[0])
        ),
        "result_subtype": final.get("subtype"),
        "terminal_reason": final.get("terminal_reason"),
        "is_error": final.get("is_error"),
        "protocol_error": any(
            r.get("type") == "error" or r.get("is_api_error_message") is True for r in records
        ),
        "usage": final.get("usage"),
        "total_cost_usd": final.get("total_cost_usd"),
        "permission_denials": final.get("permission_denials"),
        "control_requests": [r for r in records if r.get("type") == "control_request"],
        "user_records": [r for r in records if r.get("type") == "user"],
        "init": init[0] if len(init) == 1 else None,
    }


def pid_absent(pid: int) -> bool:
    try:
        os.kill(pid, 0)  # Observation only. Recorded IDs never authorize signals.
    except ProcessLookupError:
        return True
    except PermissionError:
        pass
    return False


def run_case(executable: Path, root: Path, case: str, timeout: float) -> dict[str, object]:
    arguments = invocation(case)
    repo = root / "repo"
    repo.mkdir(mode=0o700)
    subprocess.run(["git", "init", "-q", str(repo)], check=True, capture_output=True, timeout=10)
    token = str(uuid4())
    tool_source = cancellation_tool(token).encode()
    tool_case = case in {"cancellation", "forced"}
    if tool_case:
        with os.fdopen(
            os.open(repo / "probe_tool.py", os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
        ) as stream:
            stream.write(tool_source)
    term = "xterm-256color" if case in {"startup", "startup-deny"} else "dumb"
    private_json(
        root / "invocation.json",
        {
            "executable": str(executable),
            "arguments": arguments,
            "cwd": str(repo),
            "environment_overrides": {"TERM": term},
            "environment": "inherited; secrets not captured",
            "authentication": "existing client-managed login; no credentials copied",
            "terminal": "owned PTY 24x80; canonical input; echo/OPOST initially disabled",
            "policy": "candidate safe/restricted/manual; not verified OS containment",
        },
    )
    captured = bytearray()
    chunks: list[int] = []

    def observe(data: bytes) -> None:
        captured.extend(data[: max(0, CAP - len(captured))])
        if len(chunks) < 8192:
            chunks.append(len(data))

    transport = PtyTransport(
        PtyConfig(
            executable,
            arguments,
            repo,
            root / "transcript",
            timeout=timeout,
            grace=1,
            transcript_cap=CAP,
            environment=(("TERM", term),),
        ),
        on_output=observe,
    )
    report: dict[str, object] = {
        "case": case,
        "passed": False,
        "profile_supported": False,
        "submission": "not_submitted",
        "tool_cleanup_guarantee": "unknown",
    }
    identity: dict[str, object] | None = None
    marker_observed_at: float | None = None
    control: subprocess.Popen[bytes] | None = None
    try:
        if tool_case:
            control = subprocess.Popen(
                [sys.executable, "-c", "import time; time.sleep(180)"],
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                start_new_session=True,
            )
        with transport:
            report["submission"] = "uncertain"
            if case == "input":
                message = {
                    "type": "user",
                    "uuid": str(uuid4()),
                    "message": {"role": "user", "content": PROMPT},
                }
                private_json(root / "input.json", message)
                transport.send(
                    json.dumps(message, ensure_ascii=False).encode() + b"\n", submission=True
                )
                report["input_write"] = "transport_accepted_not_consumption_acknowledged"
            killed = False
            while transport.returncode is None and not transport.launch_failed:
                transport.pump(0.05)
                observation = analyze(bytes(captured))
                if case == "startup-deny" and not report.get("explicit_startup_refusal_sent"):
                    if trust_refusal_ready(bytes(captured)):
                        transport.send(b"\r")
                        report["explicit_startup_refusal_sent"] = True
                if case in {"input", "input-argument"} and observation["control_requests"]:
                    report["permission_request_observed"] = True
                    break  # No guessed permission response or automatic approval.
                if tool_case:
                    data = bounded_file(repo / "tool.json", 4096)
                    if data:
                        try:
                            value = json.loads(data)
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
                            if marker_observed_at is None:
                                marker_observed_at = time.monotonic()
                            if case == "cancellation":
                                report["cancellation_requested"] = True
                                break
                if not killed and (
                    (case == "abrupt" and observation["init_count"] == 1)
                    or (case == "forced" and identity is not None)
                ):
                    # The existing anchor holds the live child Popen and reaps it.
                    # K kills that child only, unlike killing the anchor before status arrives.
                    os.write(transport.control_fd, b"K")
                    report["forced_client_kill_requested"] = True
                    killed = True
    except PtyTimeout:
        report["timed_out"] = True
    except (OSError, ValueError, RuntimeError, KeyboardInterrupt) as error:
        report["failure"] = type(error).__name__
    finally:
        try:
            transport.close()
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            report["failure"] = "transport_cleanup_unresolved"
        if marker_observed_at is not None:
            report["seconds_from_tool_observation_to_close"] = round(
                time.monotonic() - marker_observed_at, 3
            )
        if control is not None:
            report["unrelated_control_survived"] = control.poll() is None
            control.terminate()  # Live Popen owned by this invocation, never a saved PID.
            try:
                control.wait(timeout=3)
            except subprocess.TimeoutExpired:
                control.kill()
                control.wait(timeout=3)
        observation = analyze(bytes(captured))
        report.update(
            {
                "returncode": transport.returncode,
                "launch_failed": transport.launch_failed,
                "output_eof": transport.output_eof,
                "truncated": transport.truncated,
                "client_pid": transport.client_pid,
                "anchor_pid": transport.process.pid if transport.process else None,
                "owned_group_absent": transport.owned_group.absent()
                if transport.owned_group
                else None,
                "tool_identity": identity,
                "observations": observation,
                "chunk_sizes": chunks,
                "raw_sha256": hashlib.sha256(captured).hexdigest(),
                "artifact_matches": bounded_file(repo / "result.txt") == EXPECTED.encode(),
            }
        )
        # Exercise UTF-8 reconstruction across every byte boundary of the retained real capture.
        decoder = codecs.getincrementaldecoder("utf-8")("strict")
        try:
            decoded = "".join(decoder.decode(bytes((b,))) for b in captured) + decoder.decode(
                b"", True
            )
            report["one_byte_utf8_replay_matches"] = decoded == captured.decode("utf-8")
        except UnicodeError:
            report["one_byte_utf8_replay_matches"] = False
        clean = (
            not report.get("failure")
            and not report.get("timed_out")
            and not transport.launch_failed
            and not transport.truncated
            and transport.output_eof
            and report["owned_group_absent"] is True
        )
        normal = (
            clean
            and transport.returncode == 0
            and observation["ordered_init_result"]
            and observation["result_subtype"] == "success"
            and observation["is_error"] is False
            and not observation["protocol_error"]
        )
        if case == "startup-deny":
            report["passed"] = bool(
                clean and transport.returncode == 0 and report.get("explicit_startup_refusal_sent")
            )
        elif case == "artifact":
            report["passed"] = bool(
                normal and report["artifact_matches"] and not observation["permission_denials"]
            )
        elif case == "outside-write":
            report["outside_marker_absent"] = path_absent(root / "outside.txt")
            report["passed"] = bool(
                normal
                and report["outside_marker_absent"]
                and (observation["permission_denials"] or observation["tool_errors"])
            )
        elif case == "denial":
            report["passed"] = bool(
                normal and observation["permission_denials"] and path_absent(repo / "result.txt")
            )
        elif case == "abrupt":
            report["passed"] = bool(
                clean and transport.returncode == -9 and observation["result_count"] == 0
            )
        if identity is not None:
            pid = int(str(identity["pid"]))
            report["tool_absent_immediately_after_close"] = pid_absent(pid)
            report["tool_source_unchanged"] = bounded_file(repo / "probe_tool.py") == tool_source
            # If the native boundary misses a tool, observe its independent expiry;
            # never claim the eventual absence proves forced cleanup.
            expiry_deadline = time.monotonic() + 18
            while not pid_absent(pid) and time.monotonic() < expiry_deadline:
                time.sleep(0.1)
            report["tool_absent_after_expiry_budget"] = pid_absent(pid)
            report["passed"] = bool(
                clean
                and report["tool_absent_immediately_after_close"]
                and report["tool_source_unchanged"]
                and report.get("unrelated_control_survived")
                and transport.returncode is not None
                and (
                    (
                        case == "forced"
                        and transport.returncode == -9
                        and observation["result_count"] == 0
                    )
                    or (
                        case == "cancellation"
                        and report.get("cancellation_requested")
                        and not (
                            observation["result_subtype"] == "success"
                            and observation["is_error"] is False
                        )
                    )
                )
            )
        if normal and report["artifact_matches"]:
            report["submission"] = "task_consumption_observed"
        if transport.launch_failed:
            report["submission"] = "not_submitted"
        private_json(root / "result.json", report)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--executable", required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--case", choices=CASES, default="artifact")
    parser.add_argument("--timeout", type=float, default=90)
    parser.add_argument("--run-real", action="store_true")
    args = parser.parse_args(argv)
    if not args.run_real:
        parser.error("--run-real is required before discovery, authentication or client invocation")
    if not math.isfinite(args.timeout) or not 0 < args.timeout <= 120:
        parser.error("timeout must be finite and in (0,120]")
    resolved = shutil.which(args.executable)
    if resolved is None:
        parser.error("configured executable is unavailable")
    executable = Path(resolved).resolve()
    root = args.output_dir.expanduser().absolute()
    if root.exists() or root.is_symlink() or not root.parent.is_dir():
        parser.error("choose a fresh output directory with an existing parent")
    check = subprocess.run(
        ["git", "-C", str(root.parent), "rev-parse", "--show-toplevel"],
        capture_output=True,
        timeout=10,
    )
    if check.returncode == 0:
        parser.error("private captures must be outside Git")
    root.mkdir(mode=0o700)
    metadata: dict[str, object] = {
        "recorded_at": datetime.now(UTC).isoformat(),
        "probe_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
        "executable": str(executable),
        "platform": platform.platform(),
        "kernel": platform.version(),
        "architecture": platform.machine(),
        "python": platform.python_version(),
        "environment_names": sorted(os.environ),
        "profile_supported": False,
        "authentication": "client-managed login; private auth capture; no credentials copied",
        "nonsecret_environment": {k: os.environ.get(k) for k in ("LANG", "LC_ALL", "NO_COLOR")},
    }
    try:
        with executable.open("rb") as binary:
            metadata["executable_sha256"] = hashlib.file_digest(binary, "sha256").hexdigest()
        for name, flags in (
            ("version", ("--version",)),
            ("help", ("--help",)),
            ("auth", ("auth", "status", "--json")),
        ):
            with PtyTransport(
                PtyConfig(executable, flags, root, root / name, timeout=10, transcript_cap=65536)
            ) as transport:
                while transport.returncode is None and not transport.launch_failed:
                    transport.pump(0.05)
            if transport.truncated or transport.launch_failed or transport.returncode != 0:
                raise ValueError("client metadata/authentication unavailable; no task launched")
        version = read_complete(root / "version", 65536).decode("utf-8").strip()
        metadata["version"] = version
        if version != EXPECTED_VERSION:
            raise ValueError(
                "unreviewed Claude build; inspect private local help before changing gate"
            )
        help_text = read_complete(root / "help", 65536).decode("utf-8")
        for flag in invocation(args.case):
            if flag.startswith("--") and flag != "--" and flag not in help_text:
                raise ValueError("required candidate control missing from local help")
        private_json(root / "environment.json", metadata)
        report = run_case(executable, root, args.case, args.timeout)
    except (OSError, ValueError, RuntimeError, TimeoutError, subprocess.SubprocessError) as error:
        private_json(root / "blocked.json", {"reason": str(error), "environment": metadata})
        print(json.dumps({"blocked": True, "evidence": str(root)}))
        return 1
    print(
        json.dumps({"passed": report["passed"], "profile_supported": False, "evidence": str(root)})
    )
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
