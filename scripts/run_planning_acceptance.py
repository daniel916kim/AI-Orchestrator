"""Opt-in real goal/review/synthesis acceptance; never substitute a generated graph."""

import argparse
import hashlib
import json
import os
import signal
import subprocess
import sys
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from ai_orchestrator.config import load_config
from ai_orchestrator.domain.planning import bounded_json
from ai_orchestrator.orchestration.handoffs import verified_bytes
from ai_orchestrator.orchestration.submission import RunSpec
from ai_orchestrator.orchestration.synthesis import validate_synthesis
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import inspect_plan, inspect_run
from ai_orchestrator.storage.repositories import Store
from scripts.prepare_cli_acceptance import private_json
from scripts.prepare_planning_acceptance import CASES, OUTPUTS
from scripts.run_graph_acceptance import replay_ids
from scripts.run_release_acceptance import ReleaseAcceptance, read, require


def topology(proposal: dict[str, Any]) -> tuple[list[str], str]:
    """Identify semantic outputs, never depend on model task names or wording."""
    tasks = proposal["tasks"]
    require(len(tasks) == 3, "goal requires exactly three tasks")
    by_output = {path: task for task in tasks for path in task["artifact_paths"]}
    require(set(by_output) == set(OUTPUTS), "goal outputs differ")
    require(all(len(task["artifact_paths"]) == 1 for task in tasks), "outputs share a task")
    producers = [by_output[path] for path in ("left.txt", "right.txt")]
    consumer = by_output["summary.txt"]
    keys = [task["key"] for task in producers]
    require(all(not task.get("dependencies") for task in producers), "producers not independent")
    require(set(consumer.get("dependencies", [])) == set(keys), "consumer dependencies differ")
    bindings = {(item["dependency"], item["artifact"]) for item in consumer["artifact_inputs"]}
    require(bindings == set(zip(keys, ("left.txt", "right.txt"), strict=True)), "bindings differ")
    return keys, str(consumer["key"])


class PlanningAcceptance(ReleaseAcceptance):
    cases = CASES
    evidence_kind = "real_client"

    def __init__(self, directory: Path, *, verify_only: bool = False) -> None:
        super().__init__(directory, verify_only=verify_only)
        self.tearing_down = False
        self.run_id = ""
        self.observers: list[subprocess.Popen[bytes]] = []
        self.report.update(
            phase6_complete=False,
            evidence_kind=self.evidence_kind,
            real_acceptance_run=self.evidence_kind == "real_client",
        )

    def cli(self, *args: str, allow: tuple[int, ...] = (0,)) -> tuple[int, str]:
        if not self.tearing_down:
            return super().cli(*args, allow=allow)
        # Cleanup must remain available when private evidence storage is full.
        result = subprocess.run(
            [*self.command, *args], stdin=subprocess.DEVNULL, capture_output=True, timeout=120
        )
        require(result.returncode in allow, f"CLI {args[:2]} exited {result.returncode}")
        return result.returncode, result.stdout.decode()

    def engine(self, *args: str) -> bytes:
        profile = load_config(self.config).select_client(self.case["client"], needs_write=True)
        assert profile.container is not None
        result = subprocess.run(
            [profile.executable, "--host", f"unix://{profile.container.socket}", *args],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
        )
        if not self.tearing_down:
            self.sequence += 1
            private_json(
                self.directory / f"{self.sequence:03}-engine.json",
                {
                    "arguments": list(args),
                    "returncode": result.returncode,
                    "stdout": result.stdout.decode(errors="replace"),
                    "stderr": result.stderr.decode(errors="replace"),
                },
            )
        require(result.returncode == 0, "engine observation/control failed")
        return result.stdout

    def live(self, role: str, count: int = 1) -> list[dict[str, Any]]:
        # Inspect durable identities, then require one engine response showing all live.
        with Database(self.state, read_only=True) as db:
            rows = db.connection.execute(
                "SELECT s.id,s.attempt_id,s.task_id,w.path,s.payload FROM sessions s "
                "JOIN tasks t ON t.id=s.task_id JOIN workspaces w ON w.attempt_id=s.attempt_id "
                "WHERE s.run_id=? AND t.role=? AND s.state='running' "
                "AND t.state IN ('running','waiting_for_input','waiting_for_inspection') "
                "AND EXISTS ("
                "SELECT 1 FROM events e WHERE e.session_id=s.id AND e.kind='submission_observed' "
                "AND json_extract(e.payload,'$.state')='submitted') ORDER BY s.id",
                (self.run_id, role),
            ).fetchall()
        live = []
        for sid, attempt, task, workspace, payload in rows:
            session = json.loads(payload)["record"]
            journal = self.state / "containers" / sid / "scope.json"
            if not journal.exists() or not session["client_session_id"]:
                continue
            scope = read(journal)
            if scope["state"] != "created":
                continue
            live.append(
                {
                    "session": sid,
                    "attempt": attempt,
                    "task": task,
                    "workspace": workspace,
                    "client": session["client_session_id"],
                    "scope": scope,
                }
            )
        if len(live) != count:
            return []
        records = json.loads(
            self.engine("container", "inspect", *[item["scope"]["container_id"] for item in live])
        )
        if not all(row["State"]["Running"] for row in records):
            return []
        for item, row in zip(live, records, strict=True):
            require(row["Id"] == item["scope"]["container_id"], "container identity changed")
            expected_image = (
                self.case.get("role_image", self.case["image"])
                if role != "worker"
                else self.case["image"]
            )
            require(row["Image"] == expected_image, "image changed")
            require(
                any(
                    m["Source"] == item["workspace"] and m["Destination"] == "/workspace"
                    for m in row["Mounts"]
                ),
                "workspace mount differs",
            )
        evidence = self.directory / f"live-{role}.json"
        if evidence.exists():
            evidence = self.directory / f"live-{role}-{time.time_ns()}.json"
        private_json(evidence, {"sessions": live, "engine": records})
        return live

    def observe(self, label: str, after: int = 0) -> int:
        with (
            (self.directory / f"{label}.stdout").open("xb") as output,
            (self.directory / f"{label}.stderr").open("xb") as error,
        ):
            observer = subprocess.Popen(
                [*self.command, "run", "attach", self.run_id, "--after", str(after)],
                stdin=subprocess.DEVNULL,
                stdout=output,
                stderr=error,
            )
        self.observers.append(observer)
        self.until(lambda: (self.directory / f"{label}.stdout").stat().st_size, 10)
        observer.send_signal(signal.SIGINT)
        observer.wait(timeout=10)
        require(observer.returncode == 130, "observer did not detach during active run")
        ids = replay_ids(self.directory / f"{label}.stdout")
        require(ids[0] > after, "reconnect replay repeated events")
        return ids[-1]

    def plan(self) -> Any:
        return self.json("run", "plan", self.run_id)

    def decide(self, review: Any, action: str) -> None:
        self.cli(
            "run",
            "plan",
            self.run_id,
            action,
            "--proposal-id",
            review["proposal_id"],
            "--revision",
            str(review["revision"]),
            "--digest",
            review["digest"],
        )

    def cancel_role(self, role: str) -> None:
        live = self.until(lambda: self.live(role), 600)
        began = time.monotonic()
        self.cli("run", "cancel", self.run_id)
        require(self.finished(self.run_id, 12) == "cancelled", "cancellation outcome differs")
        require(time.monotonic() - began < 12, "cancellation deadline exceeded")
        self.report.update(
            cancelled_role=role,
            cancelled_sessions=live,
            cancellation_seconds=time.monotonic() - began,
        )

    def workflow(self) -> None:
        self.serve("planning")
        self.report["engine"] = json.loads(self.engine("version", "--format", "{{json .}}"))
        self.run_id = self.start("spec.json", self.case["request_id"])
        self.report["run_id"] = self.run_id
        case = self.case["case"]
        if case == "cancel-planner":
            self.cancel_role("planner")
        elif case != "graph":
            if case == "review":
                live = self.until(lambda: self.live("planner"), 120)
                cursor = self.observe("planning-observer")
                require(self.live("planner") == live, "planner changed or finished during detach")
                self.report["planning_detach_cursor"] = cursor
            review = self.until(lambda: p if (p := self.plan()).get("validation") else None, 240)
            require(review["validation"]["valid"], "proposal invalid")
            topology(review["saved_proposal"])
            private_json(self.directory / "proposal-inspection.json", review)
            if case != "validated":
                require(review["pending_review"], "worker dispatch preceded review")
                require(
                    not self.rows("SELECT id FROM tasks WHERE role='worker'"),
                    "workers exist before acceptance",
                )
                if case == "review":
                    self.observe("review-observer", self.report["planning_detach_cursor"])
                    require(self.plan() == review, "review changed across reconnect")
                self.decide(review, "--reject" if case == "reject" else "--accept")
            if case in {"review", "validated"}:
                live = self.until(lambda: self.live("worker", 2), 180)
                for field in ("session", "attempt", "workspace", "client"):
                    require(len({row[field] for row in live}) == 2, "workers share " + field)
            if case == "cancel-synthesis":
                self.cancel_role("synthesis")
        self.finished(self.run_id, 900)
        private_json(self.directory / "final-inspection.json", self.inspect(self.run_id))
        if case != "graph":
            private_json(self.directory / "final-plan.json", self.plan())
        self.verify_final()

    def verify_final(self) -> None:
        """Shared live/offline audit of immutable evidence and exact outcomes."""
        final = read(self.directory / "final-inspection.json")
        require(final["run"]["record"]["id"] == self.run_id, "wrong run evidence")
        with Database(self.state, read_only=True) as db:
            current = inspect_run(Store(db), UUID(self.run_id))
            for field in ("run", "planning", "graph", "role_executions", "run_syntheses"):
                require(
                    final.get(field) == current.get(field), "saved inspection differs: " + field
                )
        require(not final.get("omitted"), "inspection omitted required evidence")
        case = self.case["case"]
        expected = (
            "cancelled"
            if case in {"reject", "cancel-planner", "cancel-synthesis"}
            else "failed"
            if case == "partial"
            else "succeeded"
        )
        require(final["run"]["record"]["state"] == expected, "aggregate outcome differs")
        for cleanup in final["cleanup"]:
            require(
                all(
                    cleanup["payload"][key]
                    for key in ("group_absent", "descriptors_closed", "tool_cleanup_verified")
                ),
                "cleanup uncertain",
            )
        require(len(final["cleanup"]) == len(final["attempts"]), "missing attempt cleanup")
        for session in final["sessions"]:
            scope = read(self.state / "containers" / session["record"]["id"] / "scope.json")
            require(
                scope["state"] == "removed" and not scope["command_cleanup_uncertain"],
                "container cleanup incomplete",
            )
        if case in {"reject", "cancel-planner"}:
            require(not final["graph"], "workers materialized after rejection/cancellation")
            require(len(final["attempts"]) == 1, "unexpected role launch")
            if case == "reject":
                require(
                    final["planning"]["proposal"]["decision"] == "rejected",
                    "exact proposal rejection was not saved",
                )
            return
        if case == "graph":
            require(final["planning"] is None, "explicit graph invoked planning")
            require(len(final["attempts"]) == 1, "explicit graph invoked extra sessions")
            require(final["run_validations"][0]["state"] == "succeeded", "graph checks failed")
            return
        plan = read(self.directory / "final-plan.json")
        producers, consumer = topology(plan["saved_proposal"])
        with Database(self.state, read_only=True) as db:
            saved = inspect_plan(Store(db), UUID(self.run_id))
        require(saved == plan, "saved proposal inspection differs from durable evidence")
        require(
            hashlib.sha256(bounded_json(plan["authority"])).hexdigest() == plan["envelope_digest"],
            "authority digest differs",
        )
        require(
            RunSpec.from_mapping(plan["graph"], base_dir=self.directory).fingerprint()
            == plan["graph_digest"],
            "normalized graph digest differs",
        )
        require(
            plan["decision"] == "accepted" and plan["validation"]["valid"], "graph not accepted"
        )
        require(
            plan["graph_digest"] == final["planning"]["accepted_graph_digest"],
            "accepted graph digest differs",
        )
        raw = verified_bytes(
            self.state,
            plan["artifact_path"],
            (self.state / plan["artifact_path"]).stat().st_size,
            plan["digest"],
        )
        require(json.loads(raw) == plan["saved_proposal"], "proposal bytes differ")
        require(
            final["planning"]["proposal"]["decision_evidence"]["automatic"]
            == (case == "validated"),
            "acceptance authority differs",
        )
        if case == "cancel-synthesis":
            require(
                any(row["role"] == "synthesis" for row in final["role_executions"]),
                "synthesis never launched",
            )
            require(
                all(
                    t["record"]["state"] == "succeeded"
                    for t in final["tasks"]
                    if t["record"]["role"] == "worker"
                ),
                "synthesis cancellation changed worker outcomes",
            )
            require(
                final["run_validations"][0]["state"] == "succeeded",
                "synthesis cancellation lost combined validation",
            )
            return
        synthesis = final["run_syntheses"][0]
        require(synthesis["state"] == "succeeded", "synthesis failed")
        context = synthesis["context"]
        require(
            hashlib.sha256(bounded_json(context)).hexdigest() == synthesis["context_digest"],
            "synthesis context changed",
        )
        raw = verified_bytes(
            self.state,
            synthesis["artifact_path"],
            synthesis["artifact_bytes"],
            synthesis["artifact_digest"],
        )
        validate_synthesis(raw, context, 128 * 1024)
        narrative = json.loads(raw)
        require(
            narrative["task_references"]
            and narrative["artifact_references"]
            and narrative["check_references"],
            "synthesis does not cite evidence",
        )
        require(
            context["checkpoint"] == final["integrations"][0]["checkpoint"],
            "synthesis uses stale checkpoint",
        )
        with Database(self.state, read_only=True) as db:
            workspaces = [
                json.loads(row[0])["record"]
                for row in db.connection.execute(
                    "SELECT w.payload FROM workspaces w JOIN tasks t ON t.id=w.task_id "
                    "WHERE t.role='synthesis'"
                )
            ]
            role_bundles = db.connection.execute(
                "SELECT count(*) FROM change_bundles b JOIN attempts a ON a.id=b.attempt_id "
                "JOIN tasks t ON t.id=a.task_id WHERE t.role!='worker'"
            ).fetchone()[0]
        require(
            len(workspaces) == 1 and workspaces[0]["base_commit"] == context["checkpoint"],
            "synthesis workspace did not use the final checkpoint",
        )
        require(
            git(Path(workspaces[0]["path"]), "rev-parse", "HEAD").decode().strip()
            == context["checkpoint"],
            "synthesis workspace checkpoint changed",
        )
        require(role_bundles == 0, "role edits entered integration")
        worker_tasks = [t for t in final["tasks"] if t["record"]["role"] == "worker"]
        if case == "partial":
            require(
                any(t["record"]["state"] == "failed" for t in worker_tasks),
                "missing ordinary worker failure",
            )
            require(context["validation"]["state"] != "succeeded", "partial checks claim success")
            require(
                narrative["limitations"] and narrative["unresolved_work"],
                "partial synthesis omits limitations/unresolved work",
            )
            return
        require(
            len(worker_tasks) == 3
            and all(t["record"]["state"] == "succeeded" for t in worker_tasks),
            "workers failed",
        )
        validation = final["run_validations"][0]
        require(
            validation["state"] == "succeeded"
            and validation["checkpoint"] == context["checkpoint"],
            "combined checks not bound to final checkpoint",
        )
        require(
            all(
                row["evidence"]["result"]["status"] == "passed"
                for row in final["combined_check_results"]
            ),
            "combined checks failed",
        )
        require(
            [row["state"] for row in final["integration_steps"]] == ["applied"] * 3,
            "worker integration incomplete",
        )
        require(len(final["handoff_deliveries"]) == 2, "missing consumer handoffs")
        with Database(self.state, read_only=True) as db:
            keys = dict(db.connection.execute("SELECT task_key,task_id FROM submitted_tasks"))
            consumer_start = db.connection.execute(
                "SELECT min(id) FROM events WHERE task_id=? AND kind='process_state_changed'",
                (keys[consumer],),
            ).fetchone()[0]
            for key in producers:
                accepted = db.connection.execute(
                    "SELECT max(id) FROM events WHERE task_id=? AND kind='task_state_changed' "
                    "AND json_extract(payload,'$.current')='succeeded'",
                    (keys[key],),
                ).fetchone()[0]
                require(
                    accepted and consumer_start and accepted < consumer_start,
                    "consumer launched before producer acceptance",
                )
            for stored, size, digest, target, workspace in db.connection.execute(
                "SELECT h.storage_path,h.size,h.sha256,d.input_path,w.path "
                "FROM handoff_deliveries d "
                "JOIN handoff_snapshots h ON h.id=d.snapshot_id "
                "JOIN dispatch_reservations r ON r.id=d.dispatch_id "
                "JOIN workspaces w ON w.attempt_id=r.attempt_id",
            ):
                require(
                    verified_bytes(self.state, stored, size, digest)
                    == (Path(workspace) / target).read_bytes(),
                    "handoff content differs",
                )
        integration = final["integrations"][0]
        for path, text in OUTPUTS.items():
            require(
                git(Path(integration["workspace_path"]), "show", context["checkpoint"] + ":" + path)
                == text.encode(),
                "final checkpoint output differs",
            )
        with Database(self.state, read_only=True) as db:
            bases = [
                json.loads(row[0])["record"]["base_commit"]
                for row in db.connection.execute(
                    "SELECT w.payload FROM workspaces w JOIN tasks t ON t.id=w.task_id "
                    "WHERE t.role='worker'"
                )
            ]
        require(
            len(bases) == 3 and set(bases) == {plan["authority"]["specification"]["base_revision"]},
            "worker source base differs",
        )

    def run(self) -> int:
        private_json(self.directory / "started.json", self.report)
        control = subprocess.Popen(
            [sys.executable, "-I", "-B", "-c", "import time; time.sleep(1800)"]
        )
        container = "ao-planning-control-" + uuid4().hex
        control_created = False
        try:
            profile = load_config(self.config).clients[0]
            assert profile.container is not None
            control_created = True
            self.engine(
                "run",
                "--pull=never",
                "--detach",
                "--name",
                container,
                "--network",
                "none",
                "--entrypoint",
                profile.container.python_executable,
                profile.container.image,
                "-I",
                "-c",
                "import time; time.sleep(1800)",
            )
            self.workflow()
            require(control.poll() is None, "unrelated process stopped")
            require(
                json.loads(self.engine("inspect", container))[0]["State"]["Running"],
                "unrelated container stopped",
            )
            self.report["unrelated_controls_alive"] = True
            self.stop()
            require(not self.containers(), "owned containers remain")
            self.source_unchanged()
            self.report["status"] = "passed"
        except (
            OSError,
            ValueError,
            RuntimeError,
            KeyError,
            TypeError,
            subprocess.SubprocessError,
        ) as error:
            self.report["failure"] = f"{type(error).__name__}: {error}"
        finally:
            self.tearing_down = True
            errors = []
            for observer in self.observers:
                if observer.poll() is None:
                    observer.kill()
                    observer.wait(timeout=10)
            try:
                if self.run_id and self.report["status"] != "passed":
                    self.cli("run", "cancel", self.run_id, allow=(0, 4))
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
            try:
                self.stop()
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
            try:
                self.source_unchanged()
            except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                errors.append(str(error))
            if control_created:
                try:
                    self.engine("rm", "--force", container)
                except (OSError, RuntimeError, subprocess.SubprocessError) as error:
                    errors.append(str(error))
            control.terminate()
            control.wait(timeout=10)
            self.report["supervisor_left_running"] = (
                self.service is not None and self.service.poll() is None
            )
            if errors or self.report["supervisor_left_running"]:
                self.report.update(status="failed", teardown_errors=errors)
            private_json(self.directory / "result.json", self.report)
        return 0 if self.report["status"] == "passed" else 1

    def verify_saved(self) -> int:
        original = read(self.directory / "result.json")
        require(original["status"] == "passed", "original case did not pass")
        require(
            original["evidence_kind"] == self.evidence_kind
            and original["real_acceptance_run"] == (self.evidence_kind == "real_client"),
            "scripted evidence cannot establish real acceptance",
        )
        require(
            not original["supervisor_left_running"] and original["unrelated_controls_alive"],
            "missing teardown/control evidence",
        )
        self.run_id = original["run_id"]
        self.verify_final()
        self.source_unchanged()
        if self.case["case"] in {"review", "validated"}:
            live = read(self.directory / "live-worker.json")
            require(
                len(live["sessions"]) == 2
                and all(row["State"]["Running"] for row in live["engine"]),
                "missing overlap",
            )
        if self.case["case"] == "review":
            require(
                replay_ids(self.directory / "review-observer.stdout")[0]
                > replay_ids(self.directory / "planning-observer.stdout")[-1],
                "bad reconnect",
            )
        if self.case["case"].startswith("cancel-"):
            require(original["cancellation_seconds"] < 12, "cancellation deadline not verified")
            role = self.case["case"].removeprefix("cancel-")
            require(
                original["cancelled_role"] == role and original["cancelled_sessions"],
                "missing live role cancellation evidence",
            )
        private_json(
            self.directory / f"audit-{time.time_ns()}.json",
            {
                "status": "verified",
                "case": self.case["case"],
                "evidence_kind": self.evidence_kind,
                "real_acceptance_run": self.evidence_kind == "real_client",
            },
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
        acceptance = PlanningAcceptance(
            args.case_dir.resolve(strict=True), verify_only=args.verify_only
        )
        outcome = acceptance.verify_saved() if args.verify_only else acceptance.run()
        print(
            json.dumps(
                {
                    "case": acceptance.case["case"],
                    "status": "verified" if args.verify_only else acceptance.report["status"],
                    "evidence": str(acceptance.directory),
                    "phase6_complete": False,
                }
            )
        )
        return outcome
    except (
        OSError,
        ValueError,
        RuntimeError,
        KeyError,
        TypeError,
        subprocess.SubprocessError,
    ) as error:
        print(f"Planning acceptance failed: {error}; inspect private evidence.", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
