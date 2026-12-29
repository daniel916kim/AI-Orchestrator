"""Once-only combined checks and bounded, digest-bound graph completion reports."""

import json
import os
import threading
import time
from dataclasses import asdict
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID

from ai_orchestrator.domain.models import CheckResult, CheckStatus
from ai_orchestrator.domain.planning import RunPhase
from ai_orchestrator.domain.states import RunState
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.planning import PlanningRepository

from .bundles import digest
from .checks import CheckRunner, native_checks
from .coordinator import Coordinator, OwnershipError
from .handoffs import verified_bytes
from .scheduler import TERMINAL_TASKS
from .submission import RunSpec
from .workspaces import WorkspaceError, bounded_git, write_private_json


def now() -> datetime:
    return datetime.now(UTC)


def encoded(value: object) -> str:
    return json.dumps(value, sort_keys=True, default=str, ensure_ascii=True)


class ReportChanged(RuntimeError):
    """A concurrent cancellation changed the report snapshot before publication."""


class CombinedDeadline(ValueError):
    """No remaining budget; this alone does not imply uncertain process cleanup."""


class RunValidator:
    """Uses the same trusted check runner as task validation; never repairs or retries.

    An unfinished journal requires inspection. Reports can describe unresolved ownership
    without claiming that cleanup or the run has finished.
    """

    def __init__(
        self, coordinator: Coordinator, cancel: threading.Event, runner: CheckRunner | None = None
    ) -> None:
        self.coordinator = coordinator
        self.store = coordinator.store
        self.db = self.store.db
        self.cancel = cancel
        self.runner = runner or native_checks()
        self.clean = True
        self.deadline = time.monotonic() + min(
            3600, self.store.runs.get(coordinator.run_id).limits.active_seconds_per_task
        )
        self.run_id = str(coordinator.run_id)
        self.directory = self.db.paths.directory(f"runs/{self.run_id}/validation")

    def _same_owner(self) -> None:
        row = self.db.connection.execute(
            "SELECT owner_id FROM coordinators WHERE run_id=?", (self.run_id,)
        ).fetchone()
        if row is None or row[0] != str(self.coordinator.owner_id):
            raise OwnershipError("run validation owner changed")

    def _snapshot(self, integration: Any) -> tuple[str, str]:
        root = Path(integration["workspace_path"])

        def git(*args: str) -> bytes:
            if self.cancel.is_set():
                raise ValueError("combined validation cancelled")
            if time.monotonic() >= self.deadline:
                raise CombinedDeadline("combined validation expired")
            try:
                return bounded_git(
                    root,
                    args,
                    timeout=min(10, self.deadline - time.monotonic()),
                    limit=1024 * 1024,
                    isolated_config=True,
                    cancel=self.cancel,
                )
            except WorkspaceError as error:
                self.clean &= not error.cleanup_uncertain
                raise

        commit = git("rev-parse", "HEAD").decode().strip()
        tree = git("rev-parse", "HEAD^{tree}").decode().strip()
        if (
            commit != integration["checkpoint"]
            or git("symbolic-ref", "HEAD").decode().strip() != f"refs/heads/{integration['branch']}"
            or git("status", "--porcelain=v1", "-z", "--untracked-files=all")
            or git("ls-files", "--others", "--ignored", "--exclude-standard", "-z")
            or git("diff", "--no-ext-diff", "--no-textconv", "HEAD", "--")
        ):
            raise ValueError("integrated checkpoint, branch, index or files changed")
        return commit, tree

    def validate(self) -> None:
        from ai_orchestrator.storage.recovery import RecoveryRepository

        if RecoveryRepository(self.db).has_holds():
            raise OwnershipError("durable recovery holds block combined checks")
        coordinator = self.coordinator
        if not all(t.task.state in TERMINAL_TASKS for t in coordinator._tasks()):
            if not coordinator._capacity().cleanup_hold:
                raise ValueError("combined validation requires settled tasks")
        with coordinator._transaction():
            self._same_owner()
            if self.db.connection.execute(
                "SELECT 1 FROM run_validations WHERE run_id=?", (self.run_id,)
            ).fetchone():
                raise OwnershipError("combined validation already reserved; replay forbidden")
            submission = self.db.connection.execute(
                "SELECT * FROM run_submissions WHERE run_id=?", (self.run_id,)
            ).fetchone()
            spec = RunSpec.from_mapping(json.loads(submission["specification"]), base_dir=Path("/"))
            if spec.fingerprint() != submission["digest"]:
                raise ValueError("authorized graph definition changed")
            integration = self.db.connection.execute(
                "SELECT * FROM integrations WHERE run_id=?", (self.run_id,)
            ).fetchone()
            checkpoint = integration["checkpoint"] if integration else None
            self.db.connection.execute(
                "INSERT INTO run_validations VALUES (?,1,?,NULL,?,'running',NULL)",
                (self.run_id, checkpoint, submission["digest"]),
            )
            coordinator._event("combined_validation_started", "Combined checks reserved", now())

        capacity = coordinator._capacity()
        fence = self.db.connection.execute(
            "SELECT cancelled,ownership_lost FROM coordinators WHERE run_id=?", (self.run_id,)
        ).fetchone()
        reason = None
        if fence["cancelled"] or self.cancel.is_set():
            reason = "run_cancelled"
        elif fence["ownership_lost"] or capacity.cleanup_hold:
            reason = "ownership_or_cleanup_unresolved"
        elif integration is None or integration["state"] != "succeeded" or integration["partial"]:
            reason = "integration_" + (integration["state"] if integration else "not_run")
        tree = None
        work = git_work = None
        state = "failed"
        try:
            if reason is None:
                work = coordinator.reserve_work("validation", at=now())
                git_work = coordinator.reserve_work("git", at=now())
                if work is None or git_work is None:
                    raise OwnershipError("combined validation worker capacity unavailable")
                checkpoint, tree = self._snapshot(integration)
                with coordinator._transaction():
                    coordinator._active()
                    self.db.connection.execute(
                        "UPDATE run_validations SET tree=? WHERE run_id=?", (tree, self.run_id)
                    )
            # A separate bounded budget, with each declared check retaining its own timeout.
            deadline = self.deadline
            passed = reason is None
            for position, check in enumerate(spec.combined_checks):
                definition = asdict(check)
                definition["argv"] = list(check.argv)
                # Persist not-run evidence before launch. A crash leaves a running stage,
                # never a reusable pass or an invitation to replay the command.
                evidence: dict[str, Any] = {
                    "checkpoint": checkpoint,
                    "tree": tree,
                    "result": asdict(
                        CheckResult(
                            check.name,
                            CheckStatus.SKIPPED,
                            expected_exit_code=check.expected_exit_code,
                        )
                    ),
                    "reason": reason or "check_not_started",
                    "cleanup_confirmed": True,
                }
                with coordinator._transaction():
                    self._same_owner()
                    self.db.connection.execute(
                        "INSERT INTO combined_check_results VALUES (?,?,?,?)",
                        (self.run_id, position, encoded(definition), encoded(evidence)),
                    )
                if reason is None:
                    if self.cancel.is_set():
                        reason = "run_cancelled"
                    elif time.monotonic() >= deadline:
                        reason = "combined_validation_deadline"
                    else:
                        coordinator._active()
                        evidence["reason"] = "check_running"
                        evidence["result"] = asdict(
                            CheckResult(
                                check.name,
                                CheckStatus.UNKNOWN,
                                expected_exit_code=check.expected_exit_code,
                            )
                        )
                        with coordinator._transaction():
                            coordinator._active()
                            self.db.connection.execute(
                                "UPDATE combined_check_results SET evidence=? "
                                "WHERE run_id=? AND position=?",
                                (encoded(evidence), self.run_id, position),
                            )
                        try:
                            execution = self.runner.run(
                                check,
                                Path(integration["workspace_path"]),
                                self.directory / f"check-{position}",
                                self.cancel,
                                deadline - time.monotonic(),
                            )
                        except Exception:
                            self.clean = False
                            raise
                        self.clean &= execution.cleanup_confirmed
                        if (
                            execution.result.name != check.name
                            or execution.result.expected_exit_code != check.expected_exit_code
                            or (
                                execution.result.status is CheckStatus.PASSED
                                and execution.result.exit_code != check.expected_exit_code
                            )
                        ):
                            raise ValueError("runner changed authorized check")
                        output = None
                        if execution.output is not None:
                            if not execution.output.resolve().is_relative_to(
                                self.directory.resolve()
                            ):
                                raise ValueError("check output escaped validation metadata")
                            output = execution.output.relative_to(self.db.paths.root).as_posix()
                        evidence.update(
                            result=asdict(execution.result),
                            reason=execution.reason,
                            cleanup_confirmed=execution.cleanup_confirmed,
                            output=output,
                            truncated=execution.truncated,
                            resolved_executable=str(execution.resolved_executable)
                            if execution.resolved_executable
                            else None,
                        )
                        if self.cancel.is_set():
                            reason = "run_cancelled"
                        elif time.monotonic() >= deadline:
                            reason = "combined_validation_deadline"
                        if reason is not None:
                            evidence["reason"] = reason
                            passed = False
                            # Retain the returned check evidence, but reject late success.
                            if not execution.cleanup_confirmed:
                                reason = "combined_check_cleanup_uncertain"
                        else:
                            if self._snapshot(integration) != (checkpoint, tree):
                                raise ValueError("check changed integrated tree")
                        if not execution.cleanup_confirmed:
                            reason = "combined_check_cleanup_uncertain"
                    if evidence["reason"] == "check_not_started":
                        evidence["reason"] = reason
                passed &= evidence["result"]["status"] == CheckStatus.PASSED
                with coordinator._transaction():
                    self._same_owner()
                    self.db.connection.execute(
                        "UPDATE combined_check_results SET evidence=? "
                        "WHERE run_id=? AND position=?",
                        (encoded(evidence), self.run_id, position),
                    )
                    coordinator._event("combined_check_finished", check.name, now())
            if reason is None:
                coordinator._active()
                if self._snapshot(integration) != (checkpoint, tree):
                    raise ValueError("integrated checkpoint changed")
            state = "succeeded" if passed else "failed"
            if not passed and reason is None:
                reason = "combined_check_not_passed"
            if not self.clean:
                state = "interrupted"
            if self.cancel.is_set() or reason == "run_cancelled":
                state = "cancelled"
        except Exception as error:
            # Runner exceptions may have left processes alive; never grant replacement authority.
            if isinstance(error, WorkspaceError):
                self.clean &= not error.cleanup_uncertain
            elif not isinstance(error, (ValueError, OwnershipError)):
                self.clean = False
            state = "cancelled" if self.cancel.is_set() else "interrupted"
            reason = "combined_validation_" + state
            if isinstance(error, CombinedDeadline) and not self.cancel.is_set():
                state, reason = "failed", "combined_validation_deadline"
        finally:
            for reservation in (git_work, work):
                if reservation is not None:
                    coordinator.finish_work(reservation, cleanup_confirmed=self.clean, at=now())
        with coordinator._transaction():
            self._same_owner()
            for position, check in enumerate(spec.combined_checks):
                self.db.connection.execute(
                    "INSERT OR IGNORE INTO combined_check_results VALUES (?,?,?,?)",
                    (
                        self.run_id,
                        position,
                        encoded(asdict(check)),
                        encoded(
                            {
                                "checkpoint": checkpoint,
                                "tree": tree,
                                "result": asdict(
                                    CheckResult(
                                        check.name,
                                        CheckStatus.SKIPPED,
                                        expected_exit_code=check.expected_exit_code,
                                    )
                                ),
                                "reason": reason or "combined_validation_interrupted",
                                "cleanup_confirmed": self.clean,
                            }
                        ),
                    ),
                )
            for row in self.db.connection.execute(
                "SELECT position,evidence FROM combined_check_results WHERE run_id=?",
                (self.run_id,),
            ).fetchall():
                unfinished = json.loads(row["evidence"])
                if unfinished.get("reason") == "check_running":
                    unfinished.update(
                        reason=reason or "combined_validation_interrupted",
                        cleanup_confirmed=self.clean,
                    )
                    self.db.connection.execute(
                        "UPDATE combined_check_results SET evidence=? "
                        "WHERE run_id=? AND position=?",
                        (encoded(unfinished), self.run_id, row["position"]),
                    )
            self.db.connection.execute(
                "UPDATE run_validations SET state=?,reason=? WHERE run_id=?",
                (state, reason, self.run_id),
            )
            coordinator._event("combined_validation_finished", state, now())

    def publish(self) -> Path:
        """Refresh a raced report snapshot without ever rerunning checks."""
        for _ in range(3):
            try:
                return self._publish()
            except ReportChanged:
                continue
        raise ReportChanged("report snapshot did not settle")

    def _publish(self) -> Path:
        """Publish only after owned workers have joined; report + state + event commit together."""
        coordinator = self.coordinator
        history = self.db.connection.execute(
            "SELECT max(id) FROM events WHERE run_id=?", (self.run_id,)
        ).fetchone()[0]
        existing = self.db.connection.execute(
            "SELECT * FROM run_reports WHERE run_id=?", (self.run_id,)
        ).fetchone()
        if existing:
            path = self.db.paths.resolve(existing["path"])
            verified_bytes(
                self.db.paths.root, existing["path"], path.lstat().st_size, existing["sha256"]
            )
            return path
        _, outcome, capacity = coordinator.inspect()
        submission = self.db.connection.execute(
            "SELECT * FROM run_submissions WHERE run_id=?", (self.run_id,)
        ).fetchone()
        tasks = []
        snapshots = {t.task.id: t for t in coordinator._tasks()}
        for row in self.db.connection.execute(
            "SELECT s.*,g.reason FROM submitted_tasks s JOIN task_gates g ON g.task_id=s.task_id "
            "WHERE s.run_id=? ORDER BY s.topological_position",
            (self.run_id,),
        ).fetchall():
            task = self.store.tasks.get(UUID(row["task_id"]))
            snapshot = snapshots[task.id]
            attempt = snapshot.accepted_attempt
            tasks.append(
                {
                    "key": row["task_key"],
                    "task": asdict(task),
                    "reason": row["reason"],
                    "artifact_inputs": json.loads(row["specification"]).get("artifact_inputs", []),
                    "accepted": snapshot.accepted,
                    "attempt": asdict(attempt) if attempt else None,
                }
            )

        def rows(table: str) -> list[dict[str, Any]]:
            return [
                dict(r)
                for r in self.db.connection.execute(
                    f"SELECT * FROM {table} WHERE run_id=?", (self.run_id,)
                ).fetchall()
            ]

        bundles = rows("change_bundles")
        inventory: list[dict[str, Any]] = []
        inventory_truncated = False
        for bundle in bundles:
            path = self.db.paths.resolve(bundle["manifest_path"])
            try:
                raw = verified_bytes(
                    self.db.paths.root,
                    bundle["manifest_path"],
                    path.lstat().st_size,
                    bundle["manifest_sha256"],
                )
                if len(raw) > 4 * 1024 * 1024:
                    raise ValueError("bundle manifest limit")
                for item in json.loads(raw)["files"]:
                    if len(inventory) >= 4096:
                        inventory_truncated = True
                        break
                    inventory.append({"attempt_id": bundle["attempt_id"], **item})
            except (ValueError, OSError):
                bundle["report_reason"] = "bundle_inventory_unverifiable"
        steps = rows("integration_steps")
        applied = {s["attempt_id"] for s in steps if s["state"] == "applied"}
        presentation = inspect_run(self.store, coordinator.run_id)
        limits = presentation.get("limitations", [])
        assert isinstance(limits, list)
        syntheses = (
            rows("run_syntheses")
            if self.db.connection.execute(
                "SELECT 1 FROM sqlite_master WHERE name='run_syntheses'"
            ).fetchone()
            else []
        )
        report = {
            "schema_version": 2,
            "run_id": self.run_id,
            "history_through_event": history,
            "goal": self.store.runs.get(coordinator.run_id).goal,
            "base_commit": submission["base_commit"],
            "specification_digest": submission["digest"],
            "aggregate": asdict(outcome),
            **(
                {
                    "synthesis": syntheses,
                    "execution_outcome": json.loads(syntheses[0]["execution_outcome"]),
                }
                if syntheses
                else {}
            ),
            "report_is_final": outcome.state is not RunState.RUNNING,
            "capacity": asdict(capacity),
            "usage_summary": presentation["usage_summary"],
            "active_time": presentation["active_time"],
            "planning": presentation["planning"],
            "role_executions": presentation.get("role_executions", []),
            "role_usage": presentation.get("role_usage"),
            "dispatch_reservations": rows("dispatch_reservations"),
            "worker_ownership": rows("coordinator_work"),
            "tasks": tasks,
            **{
                key: presentation.get(key, [])
                for key in (
                    "clients",
                    "client_selections",
                    "inspection_requests",
                    "input_deliveries",
                    "manual_controls",
                    "manual_completion_intents",
                    "sessions",
                    "cleanup",
                    "omitted",
                )
            },
            "artifact_snapshots": rows("handoff_snapshots"),
            "artifact_deliveries": [
                dict(r)
                for r in self.db.connection.execute(
                    "SELECT h.* FROM handoff_deliveries h JOIN dispatch_reservations d "
                    "ON d.id=h.dispatch_id WHERE d.run_id=?",
                    (self.run_id,),
                )
            ],
            "integration": rows("integrations"),
            "integration_steps": steps,
            "bundles": bundles,
            "change_inventory": inventory,
            "inventory_truncated": inventory_truncated,
            "unapplied_attempts": [
                b["attempt_id"] for b in bundles if b["attempt_id"] not in applied
            ],
            "combined_validation": rows("run_validations"),
            "combined_checks": [
                {
                    "position": r["position"],
                    "definition": json.loads(r["definition"]),
                    "evidence": json.loads(r["evidence"]),
                }
                for r in rows("combined_check_results")
            ],
            "unresolved_requests": [
                {"id": r["id"], "task_id": r["task_id"]}
                for r in rows("coordinator_requests")
                if not r["resolved"]
            ],
            "live_unresolved_requests": [
                {"id": r["id"], "task_id": r["task_id"], "attempt_id": r["attempt_id"]}
                for r in rows("input_requests")
                if r["status"] == "pending"
            ],
            "task_validation_events": [
                dict(r)
                for r in self.db.connection.execute(
                    "SELECT attempt_id,payload FROM events WHERE run_id=? "
                    "AND kind IN ('validation_finished','cleanup_observed') AND id IN "
                    "(SELECT max(id) FROM events GROUP BY attempt_id,kind) ORDER BY id",
                    (self.run_id,),
                )
            ],
            "limitations": [
                *limits,
                "All tasks start from the recorded base; "
                "dependencies provide declared artifacts only.",
                "Only declared checks are validated; unsupported isolation blocks checks.",
                "Unknown usage and cost remain unknown. Workspaces and evidence are retained.",
                "No merge, push, deployment, repair, retry or ownership recovery is performed.",
                "Inventory is bounded; digest-bound bundle manifests retain complete inventories.",
            ],
        }
        payload = json.loads(encoded(report))
        if len(encoded(payload).encode()) > 8 * 1024 * 1024:
            raise ValueError("run report exceeds byte limit")
        path = self.directory / "report.json"
        write_private_json(path, payload)
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
        raw = path.read_bytes()
        if len(raw) > 8 * 1024 * 1024:
            raise ValueError("run report exceeds byte limit")
        sha = digest(raw)
        relative = path.relative_to(self.db.paths.root).as_posix()
        verified_bytes(self.db.paths.root, relative, len(raw), sha)
        with coordinator._transaction():
            self._same_owner()
            latest = self.db.connection.execute(
                "SELECT max(id) FROM events WHERE run_id=?", (self.run_id,)
            ).fetchone()[0]
            if latest != history or coordinator.inspect()[1:] != (outcome, capacity):
                raise ReportChanged("run changed while publishing report")
            self.db.connection.execute(
                "INSERT INTO run_reports VALUES (?,1,?,?,?)",
                (self.run_id, relative, sha, outcome.state.value),
            )
            run = self.store.runs.get(coordinator.run_id)
            if (run.state is RunState.RUNNING and outcome.state is not RunState.RUNNING) or (
                run.state is RunState.PENDING and outcome.state is RunState.CANCELLED
            ):
                self.store.runs.transition(run, outcome.state, at=now())
                PlanningRepository(self.db).close(
                    coordinator.run_id,
                    RunPhase(outcome.state.value)
                    if outcome.state in (RunState.CANCELLED, RunState.INTERRUPTED)
                    else RunPhase.COMPLETE,
                )
            coordinator._event("run_report_published", relative, now())
        return path
