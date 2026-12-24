"""Explicit opt-in mixed production CLI acceptance; individual passes never close Phase 4."""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from ai_orchestrator.config import load_config
from ai_orchestrator.storage.database import Database
from scripts.prepare_cli_acceptance import private_json
from scripts.prepare_mixed_acceptance import CASES, MANUAL_GATE
from scripts.run_graph_acceptance import Acceptance, read, require


class MixedAcceptance(Acceptance):
    adapter_kinds = frozenset({"codex", "claude"})
    cases = CASES
    phase_key = "phase4_complete"
    concurrent_cases = ("concurrent", "routing")

    def __init__(self, directory: Path, *, verify_only: bool = False) -> None:
        super().__init__(directory, verify_only=verify_only)
        self.report.update(
            manual_attachment=MANUAL_GATE,
            forced_cleanup={"status": "not_run", "procedure": "scripts.probe_container_claude"},
            overlap_kind="submitted_client_sessions_and_running_owned_containers",
        )
        self.profiles = {}
        if not verify_only:
            config = load_config(directory / "config.toml")
            self.profiles = {
                key: config.select_client(name, needs_write=True)
                for key, name in self.case["profiles"].items()
            }

    def live(self) -> list[dict[str, Any]]:
        """Observe submitted, running clients, without requiring Claude shell privileges."""
        state = self.directory / "state"
        with Database(state, read_only=True) as database:
            rows = database.connection.execute(
                "SELECT s.id,s.attempt_id,s.task_id,w.path,t.task_key,s.payload,a.payload "
                "FROM sessions s JOIN workspaces w ON w.attempt_id=s.attempt_id "
                "JOIN attempts a ON a.id=s.attempt_id "
                "JOIN submitted_tasks t ON t.task_id=s.task_id WHERE s.run_id=?",
                (self.run_id,),
            ).fetchall()
        live = []
        for sid, attempt, task, workspace, key, payload, attempt_payload in rows:
            if key not in ("left", "right"):
                continue
            journal = state / "containers" / sid / "scope.json"
            session = json.loads(payload)["record"]
            record = json.loads(attempt_payload)["record"]
            if (
                session["state"] != "running"
                or not session["client_session_id"]
                or record["submission"] != "submitted"
                or not journal.exists()
            ):
                continue
            scope = read(journal)
            if scope["state"] != "created":
                continue
            live.append(
                {
                    "session": sid,
                    "attempt": attempt,
                    "task": task,
                    "key": key,
                    "workspace": workspace,
                    "client": session["client_session_id"],
                    "scope": scope,
                    "host_observed": time.monotonic(),
                    "profile": self.case["profiles"][key],
                    "adapter": self.profiles[key].adapter_kind,
                }
            )
        return sorted(live, key=lambda item: item["key"]) if len(live) == 2 else []

    def containers(
        self, live: list[dict[str, Any]], label: str = "overlap"
    ) -> list[dict[str, Any]]:
        profile = self.profiles["left"]
        settings = profile.container
        assert settings is not None
        ids = [item["scope"]["container_id"] for item in live]
        require(len(ids) == len(set(ids)) == 2, "containers not distinct")
        require({item["adapter"] for item in live} == self.adapter_kinds, "not mixed clients")
        engine = subprocess.run(
            [
                str(profile.executable),
                "--host",
                f"unix://{settings.socket}",
                "info",
                "--format",
                "{{json .}}",
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
        )
        require(engine.returncode == 0, "engine identity unavailable")
        info = json.loads(engine.stdout)
        require(
            all(item["scope"]["engine_id"] == info["ID"] for item in live),
            "engine identity changed",
        )
        private_json(self.directory / f"{label}-engine.json", info)
        result = subprocess.run(
            [
                str(profile.executable),
                "--host",
                f"unix://{settings.socket}",
                "container",
                "inspect",
                *ids,
            ],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
        )
        require(result.returncode == 0, "cannot observe both owned containers")
        records: list[dict[str, Any]] = json.loads(result.stdout)
        self.verify_overlap(live, records)
        private_json(self.directory / f"{label}-containers.json", records)
        return records

    def verify_overlap(self, live: list[dict[str, Any]], records: list[dict[str, Any]]) -> None:
        require(len(records) == 2, "missing overlap inspection")
        require(len({row["Id"] for row in records}) == 2, "shared container")
        require(len({item["scope"]["token"] for item in live}) == 2, "shared ownership token")
        for field in ("session", "attempt", "workspace", "client"):
            require(len({item[field] for item in live}) == 2, "non-distinct " + field)
        require({item["key"] for item in live} == {"left", "right"}, "wrong live producers")
        for item, row in zip(live, records, strict=True):
            name = self.case["profiles"][item["key"]]
            expected = self.case["profile_evidence"][name]
            require(
                item["profile"] == name and item["adapter"] == expected["adapter"],
                "wrong overlap client",
            )
            require(row["Id"] == item["scope"]["container_id"], "container identity mismatch")
            require(row["State"]["Running"], "no actual running overlap; inconclusive")
            require(row["Image"] == expected["image"], "wrong client image")
            require(
                row["Config"]["Labels"]["ai-orchestrator.owner"] == item["scope"]["token"],
                "wrong container owner label",
            )
            require(
                any(
                    m["Source"] == item["workspace"] and m["Destination"] == "/workspace"
                    for m in row["Mounts"]
                ),
                "wrong workspace mount",
            )

    def verify_saved(self) -> int:
        original = read(self.directory / "result.json")
        info = read(self.directory / "overlap-engine.json")
        require(
            all(item["scope"]["engine_id"] == info["ID"] for item in original["overlap"]),
            "wrong recorded engine identity",
        )
        self.verify_overlap(original["overlap"], read(self.directory / "overlap-containers.json"))
        if self.case["case"] in self.concurrent_cases:
            reconnected = original["reconnected"]
            info = read(self.directory / "reconnected-engine.json")
            require(
                all(item["scope"]["engine_id"] == info["ID"] for item in reconnected),
                "wrong recorded reconnect engine",
            )
            self.verify_overlap(reconnected, read(self.directory / "reconnected-containers.json"))
            for before, after in zip(original["overlap"], reconnected, strict=True):
                require(
                    all(
                        before[k] == after[k]
                        for k in ("session", "attempt", "workspace", "client", "profile", "adapter")
                    )
                    and before["scope"]["container_id"] == after["scope"]["container_id"],
                    "ownership changed across reconnect",
                )
        return super().verify_saved()

    def verify_cancelled(self, live: list[dict[str, Any]]) -> None:
        # Claude's production mode cannot execute the heartbeat tool. Its cleanup is
        # engine-confirmed container removal in verify_final, not a fabricated heartbeat.
        left = next(item for item in live if item["key"] == "left")
        marker = Path(left["workspace"]) / "left-tool.json"
        if marker.exists():
            tool = read(marker)
            require(tool["token"] == self.case["token"], "wrong cancellation tool token")
            left["tool"] = tool
            super().verify_cancelled([left])
        self.report["claude_tool_cleanup"] = "separate opt-in diagnostic required"

    def verify_final(self, final: Any) -> None:
        super().verify_final(final)
        expected_names = self.case["profiles"]
        selections = {row["task_id"]: row for row in final["client_selections"]}
        clients = {row["task_id"]: row for row in final["clients"]}
        graph = read(self.directory / "graph.json")
        require(len(selections) == len(graph["tasks"]), "missing selection evidence")
        require(len(clients) == len(graph["tasks"]), "missing launch evidence")
        base = final["submission"]["base_commit"]
        require(base == graph["base_revision"], "wrong submitted base")
        # CLI inspection deliberately omits workspace records. Read the retained
        # run-scoped evidence directly, including during executable-free audits.
        with Database(self.directory / "state", read_only=True) as database:
            workspaces = database.connection.execute(
                "SELECT task_id,payload FROM workspaces WHERE run_id=?", (self.run_id,)
            ).fetchall()
        require(
            len(workspaces) == len(graph["tasks"])
            and {row[0] for row in workspaces} == {row["task_id"] for row in final["graph"]},
            "missing or unexpected workspace evidence",
        )
        for _, payload in workspaces:
            require(
                json.loads(payload)["record"]["base_commit"] == base, "workspace not at run base"
            )
        for task in final["graph"]:
            key, task_id = task["task_key"], task["task_id"]
            selection = selections[task_id]
            name = expected_names[key]
            expected = self.case["profile_evidence"][name]
            require(selection["selected_profile"] == name, "wrong selected profile")
            require(selection["adapter_kind"] == expected["adapter"], "wrong selected adapter")
            require(selection["tested_version"] == expected["version"], "wrong selected version")
            client = clients[task_id]
            require(
                client["profile"] == name
                and client["adapter"] == expected["adapter"]
                and client["version"] == expected["version"],
                "wrong launched client",
            )
            require(
                selection["verified_capabilities"]["containment"]["image"] == expected["image"],
                "wrong selected boundary",
            )
            policy = next(t for t in graph["tasks"] if t["key"] == key)
            routed = self.case["case"] == "routing"
            order = policy["client_candidates"] if routed else [name]
            require(selection["candidate_order"] == order, "wrong candidate order")
            require(selection["eligible_candidates"] == order, "unverified routing candidates")
            require(
                selection["reason"]
                == ("first_eligible_in_configured_order" if routed else "explicit_profile"),
                "wrong selection reason",
            )
        self.report["selection_verified"] = True

    def verify_handoffs(self, final: Any) -> None:
        super().verify_handoffs(final)
        with Database(self.directory / "state", read_only=True) as database:
            rows = database.connection.execute(
                "SELECT t.task_key,h.path,d.input_path FROM handoff_deliveries d "
                "JOIN handoff_snapshots h ON h.id=d.snapshot_id "
                "JOIN submitted_tasks t ON t.task_id=h.task_id "
                "JOIN dispatch_reservations r ON r.id=d.dispatch_id WHERE r.run_id=?",
                (self.run_id,),
            ).fetchall()
        require(
            {tuple(row) for row in rows}
            == {
                (key, f"{key}.txt", f".ai-orchestrator-inputs/{key}.txt")
                for key in ("left", "right")
            }
            and len(rows) == 2,
            "wrong producer/artifact/input bindings",
        )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-dir", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--verify-only", action="store_true")
    mode.add_argument("--run-real-clients", action="store_true")
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        acceptance = MixedAcceptance(
            args.case_dir.resolve(strict=True), verify_only=args.verify_only
        )
        return acceptance.verify_saved() if args.verify_only else acceptance.run()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError):
        print("Mixed acceptance failed; inspect retained private evidence.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
