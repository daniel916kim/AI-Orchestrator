"""Opt-in production supervised acceptance; permission decisions are never automatic.

The operator supplies one private operator.json per exact request. Each decision
is consumed once, before delivery; uncertain delivery is never retried. Contents
are restricted action names, not raw terminal bytes or arbitrary text.
"""

import argparse
import json
import os
import select
import signal
import stat
import subprocess
import time
from pathlib import Path
from typing import Any, cast

from ai_orchestrator.storage.database import Database
from scripts.prepare_cli_acceptance import private_json
from scripts.run_graph_acceptance import TERMINAL, read, replay_ids, require
from scripts.run_mixed_acceptance import MixedAcceptance


class ManualControls:
    """Exact operator-file and named-input controls shared by acceptance drivers."""

    command: list[str]
    run_id: str

    @staticmethod
    def operator_decision(path: Path) -> dict[str, str]:
        descriptor = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        try:
            info = os.fstat(descriptor)
            require(
                stat.S_ISREG(info.st_mode)
                and info.st_uid == os.getuid()
                and not info.st_mode & 0o077
                and info.st_size <= 4096,
                "operator decision must be a private bounded regular file",
            )
            raw = os.read(descriptor, 4097)
            require(len(raw) <= 4096, "operator decision exceeds bound")
            value = json.loads(raw)
            require(
                isinstance(value, dict)
                and set(value) == {"request", "action"}
                and all(isinstance(v, str) for v in value.values()),
                "invalid operator decision",
            )
            return cast(dict[str, str], value)
        finally:
            os.close(descriptor)

    def pending(self, snapshot: Any) -> tuple[dict[str, Any], dict[str, Any]] | None:
        for control in snapshot["manual_controls"]:
            request = next(
                (
                    r
                    for r in snapshot["inspection_requests"]
                    if r["session_id"] == control["session_id"] and r["status"] == "pending"
                ),
                None,
            )
            if request:
                return request, control
        return None

    def action(self, request: Any, control: Any, action: str) -> None:
        args = (
            "run",
            "attach",
            self.run_id,
            "--request",
            request["id"],
            "--evidence-cursor",
            str(max(control["cursor"], request["evidence_cursor"])),
            "--inspection-action",
            "input" if action in control["actions"] else action,
        )
        process = subprocess.Popen(
            [*self.command, *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            assert process.stdin is not None and process.stderr is not None
            if action in control["actions"]:
                process.stdin.write((action + "\n").encode())
                process.stdin.flush()
            expected = (
                b"consumption is uncertain"
                if action in control["actions"]
                else b"decision recorded"
            )
            self.read_until(process, expected)
        finally:
            if process.poll() is None:
                process.send_signal(signal.SIGINT)
            process.communicate(timeout=5)
        require(process.returncode in {0, 130}, "inspection command failed")

    @staticmethod
    def read_until(process: subprocess.Popen[bytes], expected: bytes) -> None:
        assert process.stderr is not None
        deadline = time.monotonic() + 10
        captured = bytearray()
        while time.monotonic() < deadline:
            ready, _, _ = select.select(
                [process.stderr], [], [], max(0, deadline - time.monotonic())
            )
            if not ready:
                break
            chunk = os.read(process.stderr.fileno(), 4096)
            require(chunk, "inspection command ended without acknowledgement")
            captured.extend(chunk)
            require(len(captured) <= 65536, "inspection output exceeded bound")
            if expected in captured:
                return
        raise TimeoutError("inspection acknowledgement deadline")


class ManualAcceptance(ManualControls, MixedAcceptance):
    adapter_kinds = frozenset({"codex", "claude-interactive"})

    def live(self) -> list[dict[str, Any]]:
        with Database(self.directory / "state", read_only=True) as database:
            rows = database.connection.execute(
                "SELECT s.id,s.attempt_id,s.task_id,w.path,t.task_key,s.payload,a.payload "
                "FROM sessions s JOIN workspaces w ON w.attempt_id=s.attempt_id "
                "JOIN attempts a ON a.id=s.attempt_id "
                "JOIN submitted_tasks t ON t.task_id=s.task_id "
                "WHERE s.run_id=?",
                (self.run_id,),
            ).fetchall()
        live = []
        for sid, attempt, task, workspace, key, payload, attempt_payload in rows:
            if key not in {"left", "right"}:
                continue
            session, record = json.loads(payload)["record"], json.loads(attempt_payload)["record"]
            journal = self.directory / f"state/containers/{sid}/scope.json"
            if (
                session["state"] != "running"
                or not session["client_session_id"]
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
                    "profile": self.case["profiles"][key],
                    "adapter": self.profiles[key].adapter_kind,
                    "submission": record["submission"],
                }
            )
        return sorted(live, key=lambda item: item["key"]) if len(live) == 2 else []

    def wait_checks(self, request: Any, control: Any) -> None:
        self.action(request, control, "wait")
        status = self.cli("supervisor", "status", retain="manual-wait-status")
        require(status["occupied_sessions"] >= 1, "waiting slot released")
        require(status["waiting_sessions"].get("waiting_for_inspection", 0) >= 1, "wait missing")
        args = (
            "run",
            "attach",
            self.run_id,
            "--inspection-action",
            "input",
            "--request",
            request["id"],
            "--evidence-cursor",
            str(max(control["cursor"], request["evidence_cursor"])),
        )
        owner = subprocess.Popen(
            [*self.command, *args],
            stdin=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.PIPE,
        )
        try:
            assert owner.stderr is not None
            self.read_until(owner, b"enter one response")
            loser = subprocess.run(
                [*self.command, *args], input=b"competing-secret\n", capture_output=True, timeout=10
            )
            require(
                loser.returncode == 4 and b"competing-secret" not in loser.stdout + loser.stderr,
                "competing owner accepted or input leaked",
            )
            private_json(
                self.directory / "claim-contention.json",
                {
                    "loser_exit_code": loser.returncode,
                    "response_not_echoed": True,
                    "request_id": request["id"],
                    "session_id": request["session_id"],
                },
            )
        finally:
            if owner.poll() is None:
                owner.send_signal(signal.SIGINT)
            owner.communicate(timeout=5)
        self.until(
            lambda: (
                not next(
                    r for r in self.inspect()["inspection_requests"] if r["id"] == request["id"]
                )["owner_id"]
            ),
            5,
        )
        before = self.attach("manual-before")
        self.until(lambda: (self.directory / "manual-before.stdout").stat().st_size, 5)
        before.send_signal(signal.SIGINT)
        before.wait(timeout=5)
        ids = replay_ids(self.directory / "manual-before.stdout")
        after = self.attach("manual-after", ids[-1])
        # A supported wait may be completely quiet. Create a durable control
        # observation to handshake replay without sending any client input.
        self.action(request, control, "wait")
        self.until(lambda: (self.directory / "manual-after.stdout").stat().st_size, 5)
        after.send_signal(signal.SIGINT)
        after.wait(timeout=5)
        require(
            replay_ids(self.directory / "manual-after.stdout")[0] > ids[-1],
            "wait reconnect cursor repeated",
        )
        snapshot = self.inspect("manual-wait-reconnected")
        current = next(r for r in snapshot["inspection_requests"] if r["id"] == request["id"])
        require(
            current["session_id"] == request["session_id"] and current["status"] == "pending",
            "wait identity changed",
        )
        self.report["wait_controls"] = {
            "exclusive_claim": True,
            "disconnect_released_claim": True,
            "same_request_reconnect": True,
            "status": status,
            "request_id": request["id"],
        }

    def verify_final(self, final: Any) -> None:
        super().verify_final(final)
        require(self.report.get("wait_controls"), "no real exclusive/reconnect evidence")
        require(self.report.get("independent_progress"), "no independent progress during wait")
        require(
            all(r["state"] == "uncertain" for r in final["input_deliveries"]),
            "delivery semantics changed",
        )
        if self.case["case"] == "concurrent":
            require(final["input_deliveries"], "no manual input was delivered")
            require(
                any(r["decision"] == "confirm_completion" for r in final["inspection_requests"]),
                "no separate completion intent",
            )
        else:
            require(
                self.report.get("cancelled_with_input_owner"), "cancellation lacked an input owner"
            )

    def verify_saved(self) -> int:
        """Audit retained evidence without runtime discovery or service startup."""
        original = read(self.directory / "result.json")
        require(
            original["real_acceptance_run"] and original["status"] == "passed",
            "no passing real evidence",
        )
        require(
            original["source_preserved"]
            and original["supervisor_stopped"]
            and original["unrelated_control_alive"],
            "teardown or control evidence missing",
        )
        self.run_id = original["run_id"]
        self.report = original
        self.verify_overlap(original["overlap"], read(self.directory / "overlap-containers.json"))
        engine = read(self.directory / "overlap-engine.json")
        require(
            all(item["scope"]["engine_id"] == engine["ID"] for item in original["overlap"]),
            "engine identity mismatch",
        )
        self.verify_final(read(self.directory / "final-inspection.json"))
        before = replay_ids(self.directory / "manual-before.stdout")
        after = replay_ids(self.directory / "manual-after.stdout")
        require(after[0] > before[-1], "invalid wait reconnect cursor")
        request = original["wait_controls"]["request_id"]
        saved = read(self.directory / "003-manual-wait-reconnected.stdout")
        require(
            any(
                r["id"] == request and r["status"] == "pending" and not r["owner_id"]
                for r in saved["inspection_requests"]
            ),
            "wait did not survive observer reconnect",
        )
        status = original["wait_controls"]["status"]
        require(
            status["occupied_sessions"] >= 1
            and status["waiting_sessions"]["waiting_for_inspection"] >= 1,
            "waiting capacity evidence missing",
        )
        with Database(self.directory / "state", read_only=True) as database:
            require(
                database.connection.execute(
                    "SELECT count(*) FROM events WHERE run_id=? AND kind='diagnostic' "
                    "AND json_extract(payload,'$.code')='inspection_wait_confirmed'",
                    (self.run_id,),
                ).fetchone()[0],
                "no operator-confirmed wait",
            )
        private_json(
            self.directory / f"verification-{time.time_ns()}.json",
            {"status": "passed", "run_id": self.run_id, "phase4_complete": False},
        )
        print(
            json.dumps({"status": "passed", "verified_only": True, "evidence": str(self.directory)})
        )
        return 0

    def run(self, *, operator_timeout_seconds: int = 7200) -> int:
        require(
            type(operator_timeout_seconds) is int and 60 <= operator_timeout_seconds <= 43200,
            "operator timeout must be between 60 and 43200 seconds",
        )
        require(self.case["case"] in {"concurrent", "cancellation"}, "not a manual case")
        self.report["operator_timeout_seconds"] = operator_timeout_seconds
        deadline = time.monotonic() + operator_timeout_seconds
        control_process = subprocess.Popen(
            [self.command[0], "-c", f"import time; time.sleep({operator_timeout_seconds + 300})"]
        )
        handled = set()
        confirmed_waits = set()
        checked = False
        try:
            private_json(self.directory / "started.json", self.report)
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
            while time.monotonic() < deadline:
                snapshot = self.inspect()
                if snapshot["run"]["record"]["state"] in TERMINAL:
                    break
                pending = self.pending(snapshot)
                if not pending:
                    time.sleep(0.1)
                    continue
                request, view = pending
                if (
                    view["stage"] in {"trust", "write", "idle"}
                    and request["id"] not in confirmed_waits
                ):
                    self.action(request, view, "wait")
                    confirmed_waits.add(request["id"])
                if view["stage"] in {"theme", "notes"} and request["id"] not in handled:
                    handled.add(request["id"])
                    self.action(request, view, view["actions"][0])
                    continue
                if view["stage"] in {"trust", "write"} and not checked:
                    live = self.until(self.live, 10)
                    self.containers(live)
                    self.report["overlap"] = live
                    self.report["overlap_kind"] = "owned_sessions_before_or_after_submission"
                    self.wait_checks(request, view)
                    checked = True
                if checked and not self.report.get("independent_progress"):
                    left_task = next(
                        t["task_id"] for t in snapshot["graph"] if t["task_key"] == "left"
                    )
                    left_state = next(
                        t["record"]["state"]
                        for t in snapshot["tasks"]
                        if t["record"]["id"] == left_task
                    )
                    require(
                        left_state not in {"failed", "interrupted", "cancelled"},
                        "independent task failed during wait",
                    )
                    if any(
                        t["task_key"] == "left"
                        and next(r for r in snapshot["tasks"] if r["record"]["id"] == t["task_id"])[
                            "record"
                        ]["state"]
                        == "succeeded"
                        for t in snapshot["graph"]
                    ):
                        self.report["independent_progress"] = True
                        self.inspect("independent-completed-during-wait")
                if (
                    self.case["case"] == "cancellation"
                    and view["stage"] == "write"
                    and self.report.get("independent_progress")
                ):
                    args = (
                        "run",
                        "attach",
                        self.run_id,
                        "--inspection-action",
                        "input",
                        "--request",
                        request["id"],
                        "--evidence-cursor",
                        str(max(view["cursor"], request["evidence_cursor"])),
                    )
                    owner = subprocess.Popen(
                        [*self.command, *args],
                        stdin=subprocess.PIPE,
                        stdout=subprocess.DEVNULL,
                        stderr=subprocess.PIPE,
                    )
                    try:
                        self.read_until(owner, b"enter one response")
                        start = time.monotonic()
                        self.cli("run", "cancel", self.run_id, retain="manual-cancel")
                        self.until(lambda: self.inspect()["run"]["record"]["state"] in TERMINAL, 12)
                        self.report["cancellation_seconds"] = time.monotonic() - start
                        self.report["cancelled_with_input_owner"] = True
                    finally:
                        if owner.poll() is None:
                            owner.send_signal(signal.SIGINT)
                        owner.communicate(timeout=5)
                    break
                if request["id"] not in handled and view["stage"] in {"trust", "write", "idle"}:
                    if view["stage"] == "write" and not self.report.get("independent_progress"):
                        time.sleep(0.1)
                        continue
                    message = {
                        "request": request["id"],
                        "stage": view["stage"],
                        "session": request["session_id"],
                        "cursor": view["cursor"],
                        "actions": view["actions"],
                    }
                    target = self.directory / "awaiting-operator.json"
                    target.write_text(json.dumps(message))
                    target.chmod(0o600)
                    if not (self.directory / "operator.json").exists():
                        time.sleep(0.1)
                        continue
                    decision = self.operator_decision(self.directory / "operator.json")
                    (self.directory / "operator.json").unlink()
                    require(decision["request"] == request["id"], "stale operator decision")
                    action = decision["action"]
                    require(
                        action in view["actions"]
                        or (action == "confirm_completion" and view["stage"] == "idle"),
                        "unsupported operator action",
                    )
                    handled.add(request["id"])
                    self.action(request, view, action)
                    if action == "confirm_completion":
                        self.action(request, view, "exit")
                    continue
                if view["stage"] == "exit-confirm" and request["id"] not in handled:
                    handled.add(request["id"])
                    self.action(request, view, "exit")
                time.sleep(0.1)
            else:
                raise TimeoutError("manual acceptance deadline")
            final = self.inspect("final")
            private_json(self.directory / "final-inspection.json", final)
            self.verify_final(final)
            require(control_process.poll() is None, "unrelated control died")
            self.report.update(
                status="passed",
                unrelated_control_alive=True,
                manual_attachment={"status": "passed"},
            )
        except (
            OSError,
            ValueError,
            RuntimeError,
            KeyError,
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
                        observer.kill()
                        observer.wait(timeout=5)
            if self.run_id and self.report["status"] != "passed":
                try:
                    self.cli("run", "cancel", self.run_id, retain="failure-cancel")
                except (OSError, RuntimeError, subprocess.SubprocessError):
                    self.report["failure_cancel_unresolved"] = True
            from scripts.prepare_graph_acceptance import source_snapshot

            try:
                self.report["source_preserved"] = source_snapshot(
                    self.directory / "source"
                ) == read(self.directory / "source-before.json")
                require(self.report["source_preserved"], "source changed")
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
            try:
                self.cli("supervisor", "stop", retain="stop")
                self.until(lambda: not (self.directory / "state/service/ipc.sock").exists(), 10)
                self.report["supervisor_stopped"] = True
            except (OSError, RuntimeError, subprocess.SubprocessError, TimeoutError) as error:
                errors.append(str(error))
            finally:
                control_process.terminate()
                control_process.wait(timeout=5)
            if errors:
                self.report.update(status="failed", teardown_errors=errors)
            private_json(self.directory / "result.json", self.report)
        print(json.dumps({"status": self.report["status"], "evidence": str(self.directory)}))
        return 0 if self.report["status"] == "passed" else 1


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--case-dir", type=Path, required=True)
    parser.add_argument("--operator-timeout-seconds", type=int, default=7200)
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--run-real-clients", action="store_true")
    modes.add_argument("--verify-only", action="store_true")
    args = parser.parse_args()
    if not 60 <= args.operator_timeout_seconds <= 43200:
        parser.error("--operator-timeout-seconds must be between 60 and 43200")
    os.umask(0o077)
    acceptance = ManualAcceptance(args.case_dir.resolve(strict=True), verify_only=args.verify_only)
    return (
        acceptance.verify_saved()
        if args.verify_only
        else acceptance.run(operator_timeout_seconds=args.operator_timeout_seconds)
    )


if __name__ == "__main__":
    raise SystemExit(main())
