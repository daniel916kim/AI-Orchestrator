"""Explicit opt-in production CLI acceptance; importing this module launches no clients.

Uses only freshly prepared disposable evidence. Failed or inconclusive cases are
retained and cannot be resumed by this driver. Journals are observation, never
signalling or cleanup authority. The production supervisor owns all worker cleanup.
"""

import argparse
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

from ai_orchestrator.config import load_config
from ai_orchestrator.storage.database import Database
from scripts.prepare_cli_acceptance import private_json
from scripts.prepare_graph_acceptance import CASES, source_snapshot

TERMINAL = {"succeeded", "failed", "cancelled", "interrupted"}


def require(condition: object, message: str) -> None:
    if not condition:
        raise RuntimeError(message)


def read(path: Path) -> Any:
    return json.loads(path.read_text())


def replay_ids(path: Path) -> list[int]:
    # Attachment also presents arbitrary client output, including incomplete JSON
    # records. Only the orchestrator's versioned event envelope carries a cursor.
    records = [
        json.loads(line)
        for line in path.read_text().splitlines()
        if line.startswith('{"version": 1, "id": ')
    ]
    ids = [row["id"] for row in records if isinstance(row, dict) and "id" in row]
    require(ids and ids == sorted(set(ids)), "missing or unordered attachment replay")
    return ids


class Acceptance:
    cases: tuple[str, ...] = CASES
    phase_key = "phase3_complete"
    concurrent_cases: tuple[str, ...] = ("concurrent",)

    def __init__(self, directory: Path, *, verify_only: bool = False) -> None:
        self.directory = directory
        self.case = read(directory / "case.json")
        require(self.case["case"] in self.cases, "unknown acceptance case")
        if not verify_only:
            require(not (directory / "started.json").exists(), "case already attempted")
            require(not (directory / "result.json").exists(), "case already attempted")
            require(not (directory / "state").exists(), "acceptance requires fresh state")
        self.command = [
            sys.executable,
            "-m",
            "ai_orchestrator",
            "--config",
            str(directory / "config.toml"),
        ]
        self.profile = (
            None
            if verify_only
            else load_config(directory / "config.toml").select_client(
                read(directory / "graph.json")["client_profile"], needs_write=True
            )
        )
        self.run_id = ""
        self.sequence = 0
        self.attachments: list[subprocess.Popen[bytes]] = []
        self.report: dict[str, Any] = {
            **self.case,
            self.phase_key: False,
            "real_acceptance_run": True,
            "status": "failed",
            "started_monotonic": time.monotonic(),
        }

    def cli(self, *args: str, retain: str | None = None) -> Any:
        completed = subprocess.run(
            [*self.command, *args], stdin=subprocess.DEVNULL, capture_output=True, timeout=45
        )
        if retain or completed.returncode:
            self.sequence += 1
            stem = f"{self.sequence:03}-{retain or 'failed-command'}"
            (self.directory / f"{stem}.stdout").write_bytes(completed.stdout)
            (self.directory / f"{stem}.stderr").write_bytes(completed.stderr)
        require(completed.returncode == 0, f"CLI {args[:2]} exited {completed.returncode}")
        output = completed.stdout.decode()
        return json.loads(output) if output.startswith("{") else output.strip()

    def inspect(self, label: str | None = None) -> Any:
        return self.cli("run", "inspect", self.run_id, retain=label)

    def until(self, predicate: Callable[[], Any], seconds: float) -> Any:
        deadline = time.monotonic() + seconds
        while time.monotonic() < deadline:
            value = predicate()
            if value:
                return value
            time.sleep(0.1)
        raise TimeoutError("acceptance handshake deadline expired")

    def live(self) -> list[dict[str, Any]]:
        state = self.directory / "state"
        with Database(state, read_only=True) as database:
            rows = database.connection.execute(
                "SELECT s.id,s.attempt_id,s.task_id,w.path,t.task_key,s.payload "
                "FROM sessions s JOIN workspaces w ON w.attempt_id=s.attempt_id "
                "JOIN submitted_tasks t ON t.task_id=s.task_id WHERE s.run_id=?",
                (self.run_id,),
            ).fetchall()
        live = []
        for sid, attempt, task, workspace, key, payload in rows:
            if key not in ("left", "right"):
                continue
            marker = Path(workspace) / f"{key}-tool.json"
            heartbeat = Path(workspace) / f"{key}-heartbeat.txt"
            journal = state / "containers" / sid / "scope.json"
            if not all(path.exists() for path in (marker, heartbeat, journal)):
                continue
            beats = heartbeat.read_text().splitlines()
            tool = read(marker)
            scope = read(journal)
            session = json.loads(payload)["record"]
            if not beats or not session["client_session_id"] or scope["state"] != "created":
                continue
            now = float(beats[-1])  # Guest clock; never subtract from host monotonic.
            if tool["expires_monotonic"] - now < 10:
                continue
            require(tool["token"] == self.case["token"], "wrong live tool token")
            require(tool["pgid"] == tool["sid"] != tool["parent_pgid"], "no escaped-session tool")
            live.append(
                {
                    "session": sid,
                    "attempt": attempt,
                    "task": task,
                    "key": key,
                    "workspace": workspace,
                    "client": session["client_session_id"],
                    "scope": scope,
                    "tool": tool,
                    "heartbeat": now,
                    "host_observed": time.monotonic(),
                }
            )
        return sorted(live, key=lambda item: item["key"]) if len(live) == 2 else []

    def containers(
        self, live: list[dict[str, Any]], label: str = "overlap"
    ) -> list[dict[str, Any]]:
        assert self.profile is not None
        settings = self.profile.container
        assert settings is not None
        ids = [item["scope"]["container_id"] for item in live]
        require(len(set(ids)) == 2, "containers not distinct")
        result = subprocess.run(
            [
                str(self.profile.executable),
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
        require(result.returncode == 0, "cannot inspect live containers")
        records: list[dict[str, Any]] = json.loads(result.stdout)
        require(all(row["State"]["Running"] for row in records), "no actual running overlap")
        for item, row in zip(live, records, strict=True):
            require(row["Id"] == item["scope"]["container_id"], "container identity mismatch")
            require(row["Image"] == settings.image, "container image mismatch")
            require(
                any(
                    mount["Source"] == item["workspace"] and mount["Destination"] == "/workspace"
                    for mount in row["Mounts"]
                ),
                "workspace mount mismatch",
            )
        private_json(self.directory / f"{label}-containers.json", records)
        return records

    def attach(self, label: str, after: int = 0) -> subprocess.Popen[bytes]:
        with (
            (self.directory / f"{label}.stdout").open("wb") as output,
            (self.directory / f"{label}.stderr").open("wb") as error,
        ):
            process = subprocess.Popen(
                [*self.command, "run", "attach", self.run_id, "--after", str(after)],
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=error,
            )
        self.attachments.append(process)
        return process

    def detach_reconnect(self, live: list[dict[str, Any]]) -> None:
        before_status = self.cli("supervisor", "status", retain="status-before")
        self.inspect("overlap-before-detach")
        first = self.attach("attach-before")
        self.until(lambda: (self.directory / "attach-before.stdout").stat().st_size, 5)
        first.send_signal(signal.SIGINT)  # This driver's live observer process, never a saved PID.
        first.wait(timeout=5)
        require(first.returncode == 130, "observer did not detach")
        ids = replay_ids(self.directory / "attach-before.stdout")
        reconnected = self.live()
        require(reconnected, "overlap finished before reconnect; inconclusive")
        self.containers(reconnected, "reconnected")

        def identity(items: list[dict[str, Any]]) -> list[tuple[str, ...]]:
            return [
                (
                    i["session"],
                    i["attempt"],
                    i["workspace"],
                    i["client"],
                    i["scope"]["container_id"],
                )
                for i in items
            ]

        require(identity(live) == identity(reconnected), "live ownership changed across reconnect")
        after_status = self.cli("supervisor", "status", retain="status-reconnected")
        require(before_status["instance_id"] == after_status["instance_id"], "supervisor changed")
        self.inspect("overlap-reconnected")
        self.report.update(
            overlap=live,
            reconnected=reconnected,
            detached_cursor=ids[-1],
            supervisor_instance=before_status["instance_id"],
        )
        second = self.attach("attach-reconnected", ids[-1])
        second.wait(timeout=240)
        require(second.returncode == 0, "graph did not complete successfully")
        after_ids = replay_ids(self.directory / "attach-reconnected.stdout")
        require(after_ids[0] > ids[-1], "replay repeated old events")
        self.report.update(replay_before=ids, replay_after=after_ids)

    def verify_final(self, final: Any) -> None:
        case = self.case["case"]
        expected = (
            "succeeded"
            if case in self.concurrent_cases
            else {"conflict": "failed", "cancellation": "cancelled"}[case]
        )
        require(final["run"]["record"]["state"] == expected, "wrong aggregate outcome")
        count = 3 if case in self.concurrent_cases else 2
        require(len(final["attempts"]) == count, "unexpected attempt count")
        require(len(final["cleanup"]) == count, "missing per-attempt cleanup")
        for event in final["cleanup"]:
            require(
                all(
                    event["payload"][key]
                    for key in ("group_absent", "descriptors_closed", "tool_cleanup_verified")
                ),
                "cleanup unresolved",
            )
        for session in final["sessions"]:
            sid = session["record"]["id"]
            scope = read(self.directory / f"state/containers/{sid}/scope.json")
            require(
                scope["state"] == "removed" and not scope["command_cleanup_uncertain"],
                "container cleanup unresolved",
            )
        require(final["run_reports"], "missing durable report")
        report = final["run_reports"][0]
        require(
            hashlib.sha256((self.directory / "state" / report["path"]).read_bytes()).hexdigest()
            == report["sha256"],
            "run report digest mismatch",
        )
        if case != "cancellation":
            require(
                all(task["record"]["state"] == "succeeded" for task in final["tasks"]),
                "accepted task evidence was lost",
            )
            if case == "conflict":
                require(final["integrations"][0]["state"] == "conflicted", "missing conflict")
                require(final["unapplied_bundles"], "missing unapplied inventory")
                require(
                    all(
                        row["evidence"]["result"]["status"] == "skipped"
                        for row in final["combined_check_results"]
                    ),
                    "conflict checks not skipped",
                )
            else:
                require(len(final["handoff_deliveries"]) == 2, "missing declared input deliveries")
                require(
                    final["run_validations"][0]["state"] == "succeeded",
                    "combined validation failed",
                )
                require(
                    all(
                        row["evidence"]["result"]["status"] == "passed"
                        for row in final["combined_check_results"]
                    ),
                    "combined check failed",
                )
                require(
                    [row["state"] for row in final["integration_steps"]] == ["applied"] * 3,
                    "integration incomplete",
                )
                self.verify_handoffs(final)

    def verify_handoffs(self, final: Any) -> None:
        with Database(self.directory / "state", read_only=True) as database:
            connection = database.connection
            consumer = next(row for row in final["graph"] if row["task_key"] == "summary")
            consumer_start = connection.execute(
                "SELECT min(id) FROM events WHERE task_id=? AND kind='process_state_changed'",
                (consumer["task_id"],),
            ).fetchone()[0]
            producers = {row["task_key"]: row["task_id"] for row in final["graph"]}
            for key in ("left", "right"):
                accepted = connection.execute(
                    "SELECT max(id) FROM events WHERE task_id=? AND kind='task_state_changed' "
                    "AND json_extract(payload,'$.current')='succeeded'",
                    (producers[key],),
                ).fetchone()[0]
                snapshotted = connection.execute(
                    "SELECT max(id) FROM events WHERE task_id=? AND kind='diagnostic' "
                    "AND json_extract(payload,'$.code')='handoff_snapshotted'",
                    (producers[key],),
                ).fetchone()[0]
                require(
                    accepted
                    and snapshotted
                    and consumer_start
                    and accepted < snapshotted < consumer_start,
                    "consumer started before producer acceptance",
                )
            deliveries = connection.execute(
                "SELECT h.storage_path,h.sha256,d.input_path,w.path FROM handoff_deliveries d "
                "JOIN handoff_snapshots h ON h.id=d.snapshot_id "
                "JOIN dispatch_reservations r ON r.id=d.dispatch_id "
                "JOIN workspaces w ON w.attempt_id=r.attempt_id WHERE r.run_id=?",
                (self.run_id,),
            ).fetchall()
            for stored, digest, target, workspace in deliveries:
                require(
                    hashlib.sha256(database.paths.resolve(stored).read_bytes()).hexdigest()
                    == digest
                    == hashlib.sha256((Path(workspace) / target).read_bytes()).hexdigest(),
                    "handoff bytes differ",
                )
        steps = final["integration_steps"]
        require(
            [row["attempt_id"] for row in steps]
            == [
                next(
                    a["record"]["owner"]["attempt_id"]
                    for a in final["attempts"]
                    if a["record"]["owner"]["task_id"] == producers[key]
                )
                for key in ("left", "right", "summary")
            ],
            "nondeterministic integration order",
        )
        require(
            final["run_validations"][0]["checkpoint"] == steps[-1]["resulting_commit"],
            "checks not bound to final checkpoint",
        )

    def verify_saved(self) -> int:
        """Audit retained real evidence without launching clients or replacing results."""
        original = read(self.directory / "result.json")
        require(original["real_acceptance_run"], "no real execution recorded")
        require(original.get("supervisor_stopped"), "supervisor cleanup unresolved")
        require(original.get("source_preserved"), "source preservation was not recorded")
        live = original["overlap"]
        require(len(live) == 2, "no two-session observation")
        for key in ("attempt", "session", "workspace", "client"):
            require(len({row[key] for row in live}) == 2, "non-distinct " + key)
        containers = read(self.directory / "overlap-containers.json")
        require(
            len(containers) == 2 and all(row["State"]["Running"] for row in containers),
            "no observed running overlap",
        )
        require(
            {row["Id"] for row in containers} == {row["scope"]["container_id"] for row in live},
            "overlap identity mismatch",
        )
        self.run_id = original["run_id"]
        final = read(self.directory / "final-inspection.json")
        require(final["run"]["record"]["id"] == self.run_id, "wrong final run")
        self.verify_final(final)
        require(
            source_snapshot(self.directory / "source")
            == read(self.directory / "source-before.json"),
            "source changed",
        )
        if self.case["case"] in self.concurrent_cases:
            require(original.get("reconnected"), "missing live reconnect")
            require(
                replay_ids(self.directory / "attach-reconnected.stdout")[0]
                > replay_ids(self.directory / "attach-before.stdout")[-1],
                "bad replay cursor",
            )
        elif self.case["case"] == "cancellation":
            require(original.get("cancellation_seconds", 999) < 12, "missing bounded cancellation")
        require(
            original.get("unrelated_control_alive") or self.case["case"] == "conflict",
            "missing control observation",
        )
        private_json(
            self.directory
            / (
                "verification.json"
                if not (self.directory / "verification.json").exists()
                else f"verification-{time.time_ns()}.json"
            ),
            {
                "status": "passed",
                "case": self.case["case"],
                "run_id": self.run_id,
                "original_driver_status": original["status"],
                self.phase_key: False,
                "real_acceptance_run": True,
                "source_preserved": True,
                "verifier_sha256": hashlib.sha256(Path(__file__).read_bytes()).hexdigest(),
            },
        )
        print(
            json.dumps({"status": "passed", "evidence": str(self.directory), "verified_only": True})
        )
        return 0

    def run(self) -> int:
        control: subprocess.Popen[bytes] | None = None
        try:
            private_json(self.directory / "started.json", self.report)
            control = subprocess.Popen(
                [sys.executable, "-I", "-B", "-c", "import time; time.sleep(360)"]
            )
            self.run_id = self.cli(
                "run",
                "start",
                "--spec",
                str(self.directory / "graph.json"),
                "--request-id",
                self.case["request_id"],
                retain="start",
            )
            self.report["run_id"] = self.run_id
            live = self.until(self.live, 100)
            require(len({row["workspace"] for row in live}) == 2, "shared workspace")
            require(len({row["attempt"] for row in live}) == 2, "shared attempt")
            self.containers(live)
            self.report["overlap"] = live
            if self.case["case"] in self.concurrent_cases:
                self.detach_reconnect(live)
            elif self.case["case"] == "cancellation":
                action = time.monotonic()
                self.report["cancel_ack"] = self.cli("run", "cancel", self.run_id, retain="cancel")
                self.until(lambda: self.inspect()["run"]["record"]["state"] in TERMINAL, 12)
                self.report["cancellation_seconds"] = time.monotonic() - action
                require(self.report["cancellation_seconds"] < 12, "cancellation deadline exceeded")
                self.verify_cancelled(live)
            else:
                self.until(lambda: self.inspect()["run"]["record"]["state"] in TERMINAL, 240)
            final = self.inspect("final")
            private_json(self.directory / "final-inspection.json", final)
            self.verify_final(final)
            require(control.poll() is None, "unrelated control did not survive")
            self.report["unrelated_control_alive"] = True
            self.report["status"] = "passed"
        except (
            OSError,
            ValueError,
            RuntimeError,
            KeyError,
            TypeError,
            subprocess.SubprocessError,
            TimeoutError,
        ) as error:
            self.report["error"] = type(error).__name__ + ": " + str(error)
        finally:
            errors = []
            for observer in self.attachments:
                if observer.poll() is None:
                    try:
                        observer.send_signal(signal.SIGINT)
                        observer.wait(timeout=5)
                    except (OSError, subprocess.SubprocessError):
                        # Only a live, unreaped observer created by this driver.
                        observer.kill()
                        observer.wait(timeout=5)
            if self.run_id and self.report["status"] != "passed":
                try:
                    self.cli("run", "cancel", self.run_id, retain="failure-cancel")
                except (OSError, RuntimeError, subprocess.SubprocessError):
                    errors.append("failure_cancel_unresolved")
            try:
                self.report["source_preserved"] = source_snapshot(
                    self.directory / "source"
                ) == read(self.directory / "source-before.json")
                require(self.report["source_preserved"], "source branch/index/files changed")
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
            # Always request production cleanup, even when source inspection failed
            # or a start timed out before its durable run identity was received.
            try:
                self.cli("supervisor", "stop", retain="stop")
                self.until(lambda: not (self.directory / "state/service/ipc.sock").exists(), 10)
                self.report["supervisor_stopped"] = True
            except (OSError, RuntimeError, subprocess.SubprocessError, TimeoutError) as error:
                errors.append(str(error))
            if control is not None:
                control.terminate()
                control.wait(timeout=5)
            if errors:
                self.report.update(status="failed", teardown_errors=errors)
            private_json(self.directory / "result.json", self.report)
        print(
            json.dumps(
                {
                    "case": self.case["case"],
                    "status": self.report["status"],
                    "evidence": str(self.directory),
                    self.phase_key: False,
                }
            )
        )
        return 0 if self.report["status"] == "passed" else 1

    def verify_cancelled(self, live: list[dict[str, Any]]) -> None:
        for item in live:
            beats = (
                (Path(item["workspace"]) / f"{item['key']}-heartbeat.txt").read_text().splitlines()
            )
            require(
                float(beats[-1]) < item["tool"]["expires_monotonic"] - 5,
                "tool reached self-expiry; cancellation inconclusive",
            )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-dir", type=Path, required=True)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument("--verify-only", action="store_true", help="Audit retained evidence offline")
    mode.add_argument(
        "--run-real-clients",
        action="store_true",
        help="Explicitly submit real model tasks using existing client login",
    )
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        acceptance = Acceptance(args.case_dir.resolve(strict=True), verify_only=args.verify_only)
        return acceptance.verify_saved() if args.verify_only else acceptance.run()
    except (OSError, ValueError, RuntimeError) as error:
        print(str(error), file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
