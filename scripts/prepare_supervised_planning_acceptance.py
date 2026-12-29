"""Prepare supervised planner/synthesis cases; launch no clients or approve input."""

import argparse
import json
import os
from collections.abc import Sequence
from pathlib import Path

from ai_orchestrator.adapters.registry import validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.planning import parse_goal
from scripts.prepare_cli_acceptance import private_json, private_text
from scripts.prepare_mixed_acceptance import profile_toml
from scripts.prepare_planning_acceptance import CASES
from scripts.prepare_planning_acceptance import prepare as prepare_workers


def prepare(config: Path, root: Path, worker: str, role: str) -> dict[str, object]:
    configuration = load_config(config)
    client = configuration.select_client(role, needs_write=True)
    worker_client = configuration.select_client(worker, needs_write=True)
    if client.adapter_kind != "claude-interactive" or worker_client.adapter_kind != "codex":
        raise ValueError("choose registered supervised Claude roles and Codex workers")
    validate_profile(client, TaskRequirements(live_input=True, forced_cleanup=True))
    if (
        client.container is None
        or worker_client.container is None
        or (client.executable, client.container.socket)
        != (worker_client.executable, worker_client.container.socket)
    ):
        raise ValueError("roles and workers require the same owned local engine")
    prepare_workers(config, root, worker)
    for case in CASES:
        directory = root / case
        spec = json.loads((directory / "spec.json").read_text())
        if case != "graph":
            spec["allowed_profiles"] = [worker, role]
            spec["planner"]["profile"] = role
            spec["synthesis"]["profile"] = role
            spec["goal"] += (
                f" All worker tasks must use profile_preferences [{json.dumps(worker)}]. "
                "Planner and synthesis must create only their declared JSON artifact using Write; "
                "do not run commands or edit other files. "
                "Stop after writing for operator completion."
            )
            spec = parse_goal(spec, base_dir=directory).to_mapping()
            (directory / "spec.json").unlink()
            private_json(directory / "spec.json", spec)
        (directory / "config.toml").unlink()
        private_text(
            directory / "config.toml",
            f"state_dir = {json.dumps(str(directory / 'state'))}\n"
            + profile_toml(worker_client)
            + profile_toml(client),
        )
        metadata = json.loads((directory / "case.json").read_text())
        metadata.update(
            role_client=role,
            role_adapter=client.adapter_kind,
            role_version=client.tested_versions[0],
            role_image=client.container.image,
        )
        (directory / "case.json").unlink()
        private_json(directory / "case.json", metadata)
    report: dict[str, object] = {
        "status": "prepared_only",
        "real_acceptance_run": False,
        "operator_decisions_required": True,
        "cases": dict.fromkeys(CASES, "not_run"),
    }
    (root / "preparation.json").unlink()
    private_json(root / "preparation.json", report)
    return report


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    parser.add_argument("--worker", default="codex-linux")
    parser.add_argument("--role", default="claude-supervised")
    args = parser.parse_args(argv)
    os.umask(0o077)
    print(
        json.dumps(
            prepare(args.config, args.output_dir.expanduser().absolute(), args.worker, args.role)
        )
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
