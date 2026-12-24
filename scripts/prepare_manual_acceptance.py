"""Prepare disposable supervised Claude cases; never execute clients or approve input."""

import argparse
import json
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.registry import validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.submission import RunSpec
from scripts.prepare_cli_acceptance import private_json, private_text
from scripts.prepare_mixed_acceptance import prepare as prepare_mixed
from scripts.prepare_mixed_acceptance import profile_toml


def prepare(config: Path, root: Path, interactive: str = "claude-supervised") -> None:
    configuration = load_config(config)
    manual = configuration.select_client(interactive, needs_write=True)
    if manual.adapter_kind != "claude-interactive":
        raise ValueError("select the registered supervised protocol")
    validate_profile(manual, TaskRequirements(live_input=True))
    prepare_mixed(config, root)
    for name in ("concurrent", "cancellation"):
        directory = root / name
        profiles = load_config(directory / "config.toml")
        graph = json.loads((directory / "graph.json").read_text())
        if name == "cancellation":
            left = next(t for t in graph["tasks"] if t["key"] == "left")
            expected_left = {r["path"]: r["expected_text"] for r in left["artifact_rules"]}
            left["brief"] = (
                left["brief"]
                .replace(
                    "This run will be cancelled by the operator; do no further work.",
                    "Then write exactly these UTF-8 file contents: " + json.dumps(expected_left),
                )
                .replace(" 60 once synchronously", " 30 once synchronously")
            )
        right = next(t for t in graph["tasks"] if t["key"] == "right")
        right.update(
            client_profile=interactive,
            brief="Use Write once to create right.txt containing exactly 23 followed by a newline. "
            "Do not use other tools, commands, network, agents, settings, or other paths. "
            "After creating the file, stop and wait for the operator.",
            artifact_paths=["right.txt"],
            artifact_rules=[{"path": "right.txt", "expected_text": "23\n"}],
        )
        right["requirements"]["live_input"] = True
        right["checks"][0]["argv"][-1] = (
            "from pathlib import Path; assert Path('right.txt').read_bytes() == b'23\\n'"
        )
        if name == "concurrent":
            expected = next(t for t in graph["tasks"] if t["key"] == "summary")["artifact_rules"][
                0
            ]["expected_text"]
            graph["combined_checks"][0]["argv"][-1] = (
                "from pathlib import Path; "
                "assert Path('left.py').read_bytes() == b'VALUE = 19\\n'; "
                "assert Path('right.txt').read_bytes() == b'23\\n'; "
                f"assert Path('summary.txt').read_text() == {expected!r}"
            )
        normalized = RunSpec.from_mapping(graph, base_dir=directory)
        (directory / "graph.json").unlink()
        private_json(directory / "graph.json", normalized.to_mapping())
        (directory / "config.toml").unlink()
        private_text(
            directory / "config.toml",
            f"state_dir = {json.dumps(str(directory / 'state'))}\n"
            + "".join(profile_toml(profiles.select_client(p.name)) for p in profiles.clients)
            + profile_toml(manual),
        )
        case = json.loads((directory / "case.json").read_text())
        case["request_id"] = str(uuid4())
        case["profiles"]["right"] = interactive
        case["profile_evidence"][interactive] = {
            "adapter": manual.adapter_kind,
            "version": manual.tested_versions[0],
            "image": manual.container.image if manual.container else None,
        }
        case["manual_attachment"] = {"status": "not_run", "protocol": "claude-interactive"}
        (directory / "case.json").unlink()
        private_json(directory / "case.json", case)
    manifest = json.loads((root / "preparation.json").read_text())
    manifest["manual_attachment"] = {
        "status": "not_run",
        "profile": interactive,
        "cases": ["concurrent", "cancellation"],
        "explicit_operator_decisions_required": True,
    }
    (root / "preparation.json").unlink()
    private_json(root / "preparation.json", manifest)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, required=True)
    parser.add_argument("--output-dir", type=Path, required=True)
    args = parser.parse_args()
    prepare(args.config, args.output_dir)


if __name__ == "__main__":
    main()
