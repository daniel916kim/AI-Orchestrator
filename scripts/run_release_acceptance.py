"""Opt-in production CLI acceptance for supervisor loss, time limits and maintenance.

One attempt per prepared case. The driver signals only the supervisor process it
launched itself; containers and journals are observed, never signalled or removed.
"""

import argparse
import json
import os
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from ai_orchestrator.config import load_config
from ai_orchestrator.orchestration.maintenance import inspect_export
from ai_orchestrator.storage.database import Database
from scripts.prepare_cli_acceptance import private_json
from scripts.prepare_graph_acceptance import source_snapshot
from scripts.prepare_release_acceptance import CASES

TERMINAL = {"succeeded", "failed", "cancelled", "interrupted"}


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def read(path: Path) -> Any:
    return json.loads(path.read_text())


class ReleaseAcceptance:
    cases: tuple[str, ...] = CASES

    def __init__(self, directory: Path, *, verify_only: bool = False) -> None:
        self.directory = directory
        self.state = directory / "state"
        self.case = read(directory / "case.json")
        require(self.case["case"] in self.cases, "unknown acceptance case")
        if not verify_only:
            require(not (directory / "started.json").exists(), "case already attempted")
            require(not (directory / "result.json").exists(), "case already attempted")
            require(not self.state.exists(), "acceptance requires fresh state")
        self.config = directory / "config.toml"
        self.command = [sys.executable, "-m", "ai_orchestrator", "--config", str(self.config)]
        self.service: subprocess.Popen[bytes] | None = None
        self.sequence = 0
        self.report: dict[str, Any] = {**self.case, "real_acceptance_run": True, "status": "failed"}

    def service_command(self, phase: str) -> list[str]:
        """The production supervisor. `phase` exists so rehearsals can script a client."""
        return [
            sys.executable,
            "-m",
            "ai_orchestrator.orchestration.supervisor",
            "--state-dir",
            str(self.state),
            "--config",
            str(self.config),
        ]

    def cli(self, *args: str, allow: tuple[int, ...] = (0,)) -> tuple[int, str]:
        completed = subprocess.run(
            [*self.command, *args], stdin=subprocess.DEVNULL, capture_output=True, timeout=120
        )
        self.sequence += 1
        stem = f"{self.sequence:03}-{'-'.join(args[:2])}"
        (self.directory / f"{stem}.stdout").write_bytes(completed.stdout)
        (self.directory / f"{stem}.stderr").write_bytes(completed.stderr)
        require(completed.returncode in allow, f"CLI {args[:2]} exited {completed.returncode}")
        return completed.returncode, completed.stdout.decode()

    def json(self, *args: str) -> Any:
        return json.loads(self.cli(*args)[1])

    def until(self, predicate: Callable[[], Any], seconds: float) -> Any:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.2)
        raise TimeoutError("acceptance handshake deadline expired")

    def serve(self, phase: str) -> None:
        with (self.directory / f"service-{phase}.log").open("xb") as log:
            self.service = subprocess.Popen(
                self.service_command(phase), stdin=subprocess.DEVNULL, stdout=log, stderr=log
            )
        service = self.service

        def ready() -> bool:
            require(service.poll() is None, "supervisor exited during startup")
            return self.cli("supervisor", "status", allow=(0, 3))[0] == 0

        self.until(ready, 60)

    def stop(self) -> None:
        if self.service is None or self.service.poll() is not None:
            return
        self.cli("supervisor", "stop", allow=(0, 3, 4))
        self.service.wait(timeout=90)

    def rows(self, query: str) -> list[tuple[Any, ...]]:
        with Database(self.state, read_only=True) as database:
            return [tuple(row) for row in database.connection.execute(query)]

    def start(self, spec: str, request: str) -> str:
        output = self.cli(
            "run", "start", "--spec", str(self.directory / spec), "--request-id", request
        )[1]
        return output.strip().splitlines()[-1]

    def inspect(self, run: str) -> Any:
        return self.json("run", "inspect", run)

    def finished(self, run: str, seconds: float = 600) -> str:
        def state() -> str | None:
            value = self.inspect(run)["run"]["record"]["state"]
            return value if value in TERMINAL else None

        return str(self.until(state, seconds))

    def containers(self) -> list[str]:
        """Running or stopped containers still recorded by this case's journals."""
        settings = load_config(self.config).clients[0]
        assert settings.container is not None
        found = []
        for journal in (self.state / "containers").glob("**/scope.json"):
            identity = read(journal)["container_id"]
            if not identity:
                continue
            listed = subprocess.run(
                [
                    settings.executable,
                    "--host",
                    f"unix://{settings.container.socket}",
                    "container",
                    "ls",
                    "--all",
                    "--quiet",
                    "--filter",
                    f"id={identity}",
                ],
                stdin=subprocess.DEVNULL,
                capture_output=True,
                timeout=30,
            )
            require(listed.returncode == 0, "engine observation unavailable")
            if listed.stdout.strip():
                found.append(identity)
        return found

    def source_unchanged(self) -> None:
        require(
            source_snapshot(self.directory / "source")
            == read(self.directory / "source-before.json"),
            "source checkout changed",
        )
        self.report["source_preserved"] = True

    def records(self) -> list[dict[str, Any]]:
        found: list[dict[str, Any]] = []
        after: list[str] = []
        while True:
            page = self.json("recovery", "inspect", *after)
            found += page["records"]
            if not page.get("next"):
                return found
            after = ["--after", page["next"]]

    def reconcile(self) -> list[dict[str, Any]]:
        while True:
            progressed = False
            for record in self.records():
                if record["hold"]:
                    code, _ = self.cli(
                        "recovery",
                        "reconcile",
                        record["id"],
                        "--expected-revision",
                        str(record["revision"]),
                        allow=(0, 4),
                    )
                    progressed |= code == 0
            if not progressed:
                return [record for record in self.records() if record["hold"]]

    def submitted(self, run: str) -> bool:
        states = [
            json.loads(payload)["state"]
            for (payload,) in self.rows(
                "SELECT payload FROM events WHERE kind='submission_observed'"
            )
        ]
        require(
            self.inspect(run)["run"]["record"]["state"] not in TERMINAL,
            "task finished before it could be interrupted; inconclusive",
        )
        return "submitted" in states

    def crash(self) -> None:
        self.serve("first")
        run = self.start("graph.json", self.case["request_id"])
        self.until(lambda: self.submitted(run), 300)
        require(self.containers(), "no owned container to abandon")
        assert self.service is not None
        self.service.kill()
        self.service.wait(timeout=10)
        attempts = self.rows("SELECT id FROM attempts")
        self.serve("restarted")
        self.until(lambda: not self.containers(), 120)
        require(self.rows("SELECT id FROM attempts") == attempts, "work was replayed")
        held = self.reconcile()
        self.report["remaining_holds"] = [record["resource_kind"] for record in held]
        require(not held, "verified container crash left unresolved holds")
        lost = self.inspect(run)["run"]["record"]["state"]
        require(lost == "interrupted", "lost run was not reported interrupted")
        require(self.rows("SELECT id FROM attempts") == attempts, "work was replayed")
        fresh = self.start("fresh.json", self.case["fresh_request_id"])
        require(self.finished(fresh) == "succeeded", "explicit fresh run failed")
        self.report["runs"] = {"lost": run, "fresh": fresh}

    def limit(self) -> None:
        self.serve("first")
        run = self.start("graph.json", self.case["request_id"])
        # Submitted work stopped by a deadline has uncertain effects, so not "failed".
        require(self.finished(run) == "interrupted", "limited run was not interrupted")
        final = self.inspect(run)
        require(len(final["attempts"]) == 1, "time limit caused a retry")
        require("active_deadline" in json.dumps(final["attempts"]), "not a time-limit failure")
        require(not self.containers(), "owned container survived the limit")
        self.report["runs"] = {"limited": run}

    def maintenance(self) -> None:
        self.serve("first")
        run = self.start("graph.json", self.case["request_id"])
        require(self.finished(run) == "succeeded", "rotating run failed")
        (retention,) = self.inspect(run)["transcript_retention"]
        require(retention["status"] == "closed", "capture did not close cleanly")
        require(retention["retained_bytes"] <= retention["cap_bytes"], "retention cap exceeded")
        require(retention["dropped_raw_bytes"] > 0, "no rotation; inconclusive")
        self.cli("run", "attach", run, "--no-follow")
        self.stop()
        exports = self.directory / "exports"
        exports.mkdir(mode=0o700)
        for name, flags in (("plain", []), ("transcripts", ["--include-transcripts"])):
            self.cli("run", "export", run, str(exports / name), *flags)
            self.cli("run", "inspect-export", str(exports / name))
        preview = self.json("cleanup", "preview", run)
        require(preview["blocked"] is None and preview["resources"], "cleanup unavailable")
        require(all(item["present"] for item in preview["resources"]), "preview removed data")
        require(self.json("cleanup", "preview", run) == preview, "preview had side effects")
        selected = [item["id"] for item in preview["resources"] if not item.get("referenced")]
        arguments = [value for identity in selected for value in ("--resource", identity)]
        self.cli("cleanup", "execute", run, *arguments)
        after = self.json("cleanup", "preview", run)
        require(
            not any(item["present"] for item in after["resources"] if item["id"] in selected),
            "selected content remains",
        )
        require(self.inspect(run)["content_deletions"], "deletions missing from history")
        for name in ("plain", "transcripts"):
            inspect_export(exports / name)
        self.report.update(runs={"maintained": run}, deleted=len(selected), retention=retention)

    def run(self) -> int:
        private_json(self.directory / "started.json", {"case": self.case["case"]})
        try:
            getattr(self, self.case["case"])()
            self.stop()
            self.source_unchanged()
            self.report["status"] = "passed"
            return 0
        except BaseException as error:
            self.report["failure"] = f"{type(error).__name__}: {error}"
            try:
                self.stop()
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                pass
            raise
        finally:
            self.report["supervisor_left_running"] = (
                self.service is not None and self.service.poll() is None
            )
            private_json(self.directory / "result.json", self.report)

    def verify_saved(self) -> int:
        """Recheck saved evidence without starting a service, client or engine."""
        result = read(self.directory / "result.json")
        require(result["status"] == "passed", "case did not pass")
        require(not result["supervisor_left_running"], "supervisor was not stopped")
        self.source_unchanged()
        states = dict(self.rows("SELECT id,state FROM runs"))
        expected = {
            "crash": {"lost": "interrupted", "fresh": "succeeded"},
            "limit": {"limited": "interrupted"},
            "maintenance": {"maintained": "succeeded"},
        }[self.case["case"]]
        require(
            {name: states[run] for name, run in result["runs"].items()} == expected,
            "saved run outcomes differ",
        )
        require(len(self.rows("SELECT id FROM attempts")) == len(expected), "unexpected attempts")
        if self.case["case"] == "maintenance":
            for name in ("plain", "transcripts"):
                inspect_export(self.directory / "exports" / name)
        private_json(
            self.directory / f"audit-{time.time_ns()}.json",
            {"case": self.case["case"], "status": "verified"},
        )
        return 0


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-dir", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--verify-only", action="store_true")
    mode.add_argument("--run-real-clients", action="store_true")
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        acceptance = ReleaseAcceptance(
            args.case_dir.resolve(strict=True), verify_only=args.verify_only
        )
        return acceptance.verify_saved() if args.verify_only else acceptance.run()
    except (OSError, ValueError, RuntimeError, KeyError, TypeError, subprocess.TimeoutExpired):
        print("Release acceptance failed; inspect retained private evidence.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
