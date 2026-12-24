"""Prepare private Phase 4 production CLI cases; never launch clients or read login data."""

import argparse
import json
import os
import shutil
import sys
from collections.abc import Sequence
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.registry import validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.domain.models import ClientProfile
from ai_orchestrator.orchestration.submission import RunSpec
from scripts.prepare_cli_acceptance import private_json, private_text
from scripts.prepare_graph_acceptance import prepare as prepare_graph

CASES = ("concurrent", "routing", "conflict", "cancellation")
MANUAL_GATE = {
    "status": "blocked",
    "reason": "Registered Codex exec and Claude print modes have no verified live input. "
    "Real approval, wait reconnect and controlled manual attachment remain required.",
}


def profile_toml(profile: ClientProfile) -> str:
    assert profile.container is not None
    settings = profile.container
    values = {
        "adapter_kind": profile.adapter_kind,
        "id": str(profile.id),
        "name": profile.name,
        "executable": str(profile.executable),
        "tested_versions": list(profile.tested_versions),
        "sandbox": profile.sandbox.value,
        "approval_policy": profile.approval_policy.value,
        "arguments": list(profile.arguments),
    }
    container = {
        "image": settings.image,
        "socket": str(settings.socket),
        "client_executable": settings.client_executable,
        "python_executable": settings.python_executable,
        "nested_sandbox": settings.nested_sandbox,
        "credential_layout": settings.credential_layout.value,
        "credential_volume": settings.credential_volume,
    }
    return (
        "[[clients]]\n"
        + "".join(f"{k} = {json.dumps(v)}\n" for k, v in values.items())
        + "[clients.capabilities]\n"
        + "".join(
            f"{key} = {json.dumps(getattr(profile.capabilities, key).value)}\n"
            for key in profile.capabilities.__dataclass_fields__
        )
        + "[clients.container]\n"
        + "".join(f"{k} = {json.dumps(v)}\n" for k, v in container.items() if v is not None)
    )


def prepare(
    config: Path, root: Path, codex: str = "codex-linux", claude: str = "claude-linux"
) -> dict[str, object]:
    configuration = load_config(config)
    profiles = [configuration.select_client(name, needs_write=True) for name in (codex, claude)]
    if [profile.adapter_kind for profile in profiles] != ["codex", "claude"]:
        raise ValueError("choose independently registered Codex and Claude profiles")
    for profile in profiles:
        validate_profile(profile, TaskRequirements(forced_cleanup=True))
        if profile.container is None:
            raise ValueError("mixed acceptance requires registered owned containers")
    assert profiles[0].container is not None and profiles[1].container is not None
    if (profiles[0].executable, profiles[0].container.socket) != (
        profiles[1].executable,
        profiles[1].container.socket,
    ):
        raise ValueError("mixed acceptance requires one local engine for overlap observation")
    # The common preparer enforces private paths, disposable sources and socket bounds.
    report = prepare_graph(config, root, codex)
    shutil.copytree(root / "concurrent", root / "routing")
    report.pop("phase3_complete")
    report.update(
        phase4_complete=False,
        manual_attachment=MANUAL_GATE,
        forced_cleanup={"status": "not_run", "procedure": "scripts.probe_container_claude"},
        cases=dict.fromkeys(CASES, "not_run"),
        profiles={
            p.name: {
                "adapter": p.adapter_kind,
                "version": p.tested_versions[0],
                "image": p.container.image if p.container else None,
            }
            for p in profiles
        },
    )
    report.pop("image")
    report.pop("tested_versions")
    for case in CASES:
        directory = root / case
        spec = json.loads((directory / "graph.json").read_text())
        spec.update(
            schema_version=3,
            goal=f"Phase 4 opt-in mixed {case} acceptance",
            repository=str(directory / "source"),
        )
        token = str(uuid4())
        tasks = spec["tasks"]
        for task in tasks:
            key = task["key"]
            name = claude if key == "right" else codex
            task["client_profile"] = name
            if case == "routing":
                task["client_profile"] = ""
                task["client_candidates"] = [name, codex if name == claude else claude]
            if key == "left":
                task["brief"] = task["brief"].replace(
                    json.loads((directory / "case.json").read_text())["token"], token
                )
            elif key == "right":
                expected = {rule["path"]: rule["expected_text"] for rule in task["artifact_rules"]}
                task["brief"] = (
                    "Use only Read, Edit and Write in this disposable repository. First Read "
                    "right.py and shared.txt separately. Do not run shell commands, network "
                    "tools or agents, edit the probe or operator files, or change policy. "
                    "Then write exactly these UTF-8 file contents: " + json.dumps(expected)
                )
        normalized = RunSpec.from_mapping(spec, base_dir=directory)
        (directory / "graph.json").unlink()
        private_json(directory / "graph.json", normalized.to_mapping())
        (directory / "config.toml").unlink()
        private_text(
            directory / "config.toml",
            f"state_dir = {json.dumps(str(directory / 'state'))}\n"
            + "".join(profile_toml(p) for p in profiles),
        )
        (directory / "case.json").unlink()
        private_json(
            directory / "case.json",
            {
                "case": case,
                "token": token,
                "request_id": str(uuid4()),
                "source_dirty": case != "conflict",
                "real_acceptance_run": False,
                "phase4_complete": False,
                "status": "not_run",
                "manual_attachment": MANUAL_GATE,
                "profiles": {"left": codex, "right": claude, "summary": codex},
                "profile_evidence": report["profiles"],
                "host": report["host"],
            },
        )
    (root / "preparation.json").unlink()
    private_json(root / "preparation.json", report)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--codex", default="codex-linux")
    parser.add_argument("--claude", default="claude-linux")
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        report = prepare(
            args.config, args.output_dir.expanduser().absolute(), args.codex, args.claude
        )
    except (OSError, ValueError, RuntimeError):
        print(
            "Mixed acceptance preparation failed; retain private partial evidence.", file=sys.stderr
        )
        return 1
    print(json.dumps(report))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
