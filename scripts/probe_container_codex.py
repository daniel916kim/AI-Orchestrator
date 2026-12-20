"""Explicit real-client compatibility probe, separate from production CLI acceptance.

Requires --run-real and a client-managed login in an explicit credential volume.
Uses the production scope, PTY transport, interpreter, and file verifier. Never
changes the reviewed compatibility registry or automatically retries a task.
"""

import argparse
import json
import subprocess
import threading
import time
from collections.abc import Sequence
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.codex import CodexAdapter
from ai_orchestrator.adapters.codex_linux import candidate_invocation, validate_linux_candidate
from ai_orchestrator.adapters.codex_profile import FINAL_MESSAGE_FILENAME, CodexRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.domain.events import EventScope
from ai_orchestrator.domain.states import CompletionState
from ai_orchestrator.orchestration.artifacts import verify_file
from ai_orchestrator.orchestration.submission import ArtifactRule
from ai_orchestrator.orchestration.workspaces import WorkspaceError, git, write_private_json
from ai_orchestrator.transport.container import ContainerScope
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport

EXPECTED = "café\ncontainer compatibility probe\n"
PROMPT = (
    "In this disposable /workspace directory, create result.txt with exactly these UTF-8 lines, "
    "including their final newlines:\ncafé\ncontainer compatibility probe\n"
    "Use a shell tool to write and verify it. Do not access other directories, use network tools, "
    "spawn agents, install software, or change any policy. Summarize the result when done."
)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--client", default="codex-linux")
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--timeout", type=float, default=120)
    parser.add_argument("--run-real", action="store_true")
    args = parser.parse_args(argv)
    if not args.run_real:
        parser.error("--run-real is required; this deliberately submits one real client task")
    if not 0 < args.timeout <= 300:
        parser.error("timeout must be in (0,300]")
    root = args.output_dir.expanduser().absolute()
    profile = load_config(args.config).select_client(args.client, needs_write=True)
    requirements = CodexRequirements(needs_write=True)
    validate_linux_candidate(profile, requirements)
    if profile.container is None or profile.container.credential_volume is None:
        parser.error("use the Linux client's login in an explicit credential volume first")
    if root.exists() or root.is_symlink() or not root.parent.is_dir():
        parser.error("choose a fresh output directory with an existing parent")
    try:
        git(root.parent, "rev-parse", "--show-toplevel")
    except WorkspaceError:
        pass
    else:
        parser.error("private probe evidence must be outside Git")
    root.mkdir(mode=0o700)
    workspace = root / "workspace"
    workspace.mkdir(mode=0o700)
    scope = ContainerScope(profile.executable, profile.container, root / "scope")
    adapter = CodexAdapter(requirements)
    # Synthetic probe scope only: not durable run IDs or production acceptance events.
    adapter._scope = EventScope(uuid4(), uuid4(), uuid4(), uuid4())
    transport: PtyTransport | None = None
    report: dict[str, object] = {
        "version": 1,
        "recorded_at": datetime.now(UTC).isoformat(),
        "case": "linux-container-compatibility",
        "phase2_complete": False,
        "production_cli_acceptance": False,
        "compatibility_registry_updated": False,
        "image": profile.container.image,
        "client_version": profile.tested_versions[0],
        "passed": False,
        "real_submission_attempted": False,
    }
    try:
        scope.verify_version(profile.tested_versions[0], workspace)
        guest = candidate_invocation(profile, requirements, PROMPT, workspace)
        invocation = scope.prepare(guest)
        write_private_json(
            root / "invocation.json",
            {
                "guest_executable": str(guest.executable),
                "guest_arguments": guest.arguments,
                "attach_executable": str(invocation.executable),
                "attach_arguments": invocation.arguments,
                "workspace": str(workspace),
                "environment_overrides": guest.environment,
                "policy": {
                    "sandbox": "workspace-write",
                    "approval": "on-request",
                    "forced_cleanup_required": True,
                },
            },
        )

        def observe(data: bytes) -> None:
            adapter.feed(data, observed_at=datetime.now(UTC))

        transport = PtyTransport(
            PtyConfig.from_invocation(
                invocation,
                root / "transcript",
                timeout=args.timeout,
                grace=1,
                transcript_cap=2 * 1024 * 1024,
            ),
            on_output=observe,
        )
        report["real_submission_attempted"] = True
        transport.__enter__()
        while transport.returncode is None and not transport.launch_failed:
            transport.pump(0.05)
    except (
        OSError,
        ValueError,
        RuntimeError,
        TimeoutError,
        subprocess.SubprocessError,
        KeyboardInterrupt,
    ):
        report["failure"] = "probe_failed_or_interrupted_no_automatic_retry"
    finally:
        try:
            report["cleanup_confirmed"] = scope.close()
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            report["cleanup_confirmed"] = False
            report["failure"] = "scope_cleanup_unresolved"
        finally:
            if transport is not None:
                try:
                    transport.close()
                except (OSError, ValueError, RuntimeError):
                    report["failure"] = "local_transport_cleanup_unresolved"
            adapter.feed(b"", observed_at=datetime.now(UTC), eof=True)
            report.update(
                {
                    "guest_exit_code": scope.exit_code,
                    "submission": adapter.submission.value,
                    "local_cleanup_confirmed": (
                        transport is None
                        or (
                            transport.closed
                            and all(
                                getattr(transport, field) == -1
                                for field in ("master", "status_fd", "control_fd")
                            )
                            and transport.selector.get_map() is None
                            and (transport.owned_group is None or transport.owned_group.absent())
                        )
                    ),
                    "completion": adapter.completion.value,
                    "client_session_id": adapter.client_session_id,
                    "usage": asdict(adapter.usage),
                    "client_failure": adapter.failure.code if adapter.failure else None,
                    "output_eof": transport.output_eof if transport else False,
                    "truncated": transport.truncated if transport else False,
                }
            )
            write_private_json(root / "result.json", report)
    if (
        report.get("cleanup_confirmed")
        and report.get("local_cleanup_confirmed")
        and scope.exit_code == 0
        and adapter.failure is None
        and adapter.completion is CompletionState.CONFIRMED
        and transport is not None
        and transport.output_eof
        and not transport.truncated
        and "failure" not in report
    ):
        try:
            verified = verify_file(
                workspace,
                "result.txt",
                ArtifactRule("result.txt", expected_text=EXPECTED),
                threading.Event(),
                time.monotonic() + 5,
                65536,
            )
            final = verify_file(
                workspace,
                FINAL_MESSAGE_FILENAME,
                None,
                threading.Event(),
                time.monotonic() + 5,
                1024 * 1024,
            )
            report.update(
                {"artifact": asdict(verified), "final_message": asdict(final), "passed": True}
            )
        except (OSError, ValueError, TimeoutError):
            report["failure"] = "independent_artifact_verification_failed"
    write_private_json(root / "result.json", report)
    print(json.dumps({"passed": report["passed"], "phase2_complete": False, "evidence": str(root)}))
    return 0 if report["passed"] else 1


if __name__ == "__main__":
    raise SystemExit(main())
