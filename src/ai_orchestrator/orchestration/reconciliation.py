"""Owner-only recovery inventory and verified cleanup; never adopt or replay work.

Recovery outcomes supplement the original lifecycle records. In particular an
interrupted decision cannot turn an accepted result into a failure or success.
External evidence is read before each short database intent transaction.
"""

import hashlib
import json
import os
from collections.abc import Iterator
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, UUID, uuid5

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.events import Diagnostic, EventScope, EventSource, Observation
from ai_orchestrator.domain.planning import RunPhase
from ai_orchestrator.domain.recovery import CleanupState, RecoveryOutcome, RecoveryRecord
from ai_orchestrator.domain.states import SubmissionState
from ai_orchestrator.storage.paths import require_private
from ai_orchestrator.storage.planning import PlanningRepository
from ai_orchestrator.storage.recovery import RecoveryRepository
from ai_orchestrator.storage.repositories import StaleRecord, Store
from ai_orchestrator.transport.container import AbandonedContainerScope, ContainerError
from ai_orchestrator.transport.process import abandoned_process_evidence

from .recovery_git import inspect_integration, inspect_workspace

TERMINAL = "'succeeded','failed','cancelled','interrupted'"


def decision(record: RecoveryRecord) -> tuple[RecoveryOutcome, str, bool]:
    """Conservative decision table. Cleanup verification is a separate operation."""
    if record.cleanup is CleanupState.CONFIRMED:
        if record.phase in {"succeeded", "failed", "cancelled", "interrupted", "exited", "created"}:
            return RecoveryOutcome.PRESERVED, "terminal_evidence_and_cleanup_preserved", False
        if record.resource_kind == "container_journal" and record.phase == "removed":
            if json.loads(record.evidence).get("command_cleanup_uncertain") is False:
                return RecoveryOutcome.PRESERVED, "recorded_removal_and_cleanup_preserved", False
    if record.resource_kind in {"container_journal", "filesystem_inventory"}:
        return RecoveryOutcome.UNRESOLVED, "ownership_or_absence_requires_verification", True
    if record.resource_kind in {
        "integrations",
        "integration_steps",
        "run_validations",
        "combined_check_results",
        "validation",
    }:
        return (
            RecoveryOutcome.INTERRUPTED,
            "validation_incomplete_preserve_checkpoint_and_output",
            True,
        )
    if record.resource_kind in {"input_requests", "inspection_requests", "input_deliveries"}:
        return RecoveryOutcome.INTERRUPTED, "lost_session_input_must_not_be_replayed", True
    if record.resource_kind in {"start_requests", "workspace_journal", "workspace_directory"}:
        return RecoveryOutcome.INTERRUPTED, "admission_interrupted_partial_resources_retained", True
    return RecoveryOutcome.INTERRUPTED, "owner_lost_submission_and_effects_may_be_uncertain", True


class Reconciliation:
    def __init__(self, store: Store, supervisor_id: str) -> None:
        self.store = store
        self.db = store.db
        self.supervisor_id = supervisor_id
        self.records = RecoveryRepository(self.db)

    def _confirmed(self, attempt_id: str | None) -> bool:
        if attempt_id is None:
            return False
        row = self.db.connection.execute(
            "SELECT payload FROM events WHERE attempt_id=? AND kind='cleanup_observed' "
            "ORDER BY id DESC LIMIT 1",
            (attempt_id,),
        ).fetchone()
        if row is None:
            return False
        data = json.loads(row[0])
        return all(
            data.get(key) is True
            for key in ("group_absent", "descriptors_closed", "tool_cleanup_verified")
        )

    def _intent(
        self,
        kind: str,
        identity: str,
        phase: str,
        *,
        run_id: str | None = None,
        task_id: str | None = None,
        attempt_id: str | None = None,
        session_id: str | None = None,
        previous_owner_id: str | None = None,
        evidence: dict[str, object] | None = None,
    ) -> None:
        submission = SubmissionState.UNKNOWN
        evidence = dict(evidence or {})
        if attempt_id:
            from ai_orchestrator.storage.accounting import elapsed_checkpoint

            evidence["active_time"] = elapsed_checkpoint(self.store, attempt_id, owner_lost=True)
            row = self.db.connection.execute(
                "SELECT payload FROM attempts WHERE id=?", (attempt_id,)
            ).fetchone()
            if row:
                observed = json.loads(row[0])["record"]["submission"]
                # Legacy not_submitted is an observation, not a pre-launch intent fence.
                if observed == "submitted":
                    submission = SubmissionState.SUBMITTED
        if previous_owner_id is None and run_id:
            owner = self.db.connection.execute(
                "SELECT owner_id FROM coordinators WHERE run_id=?", (run_id,)
            ).fetchone()
            if owner:
                previous_owner_id = owner[0]
        record = RecoveryRecord(
            str(uuid5(NAMESPACE_URL, f"recovery:{kind}:{identity}")),
            kind,
            identity,
            self.supervisor_id,
            previous_owner_id,
            run_id,
            task_id,
            attempt_id,
            session_id,
            phase,
            submission,
            CleanupState.CONFIRMED if self._confirmed(attempt_id) else CleanupState.UNRESOLVED,
            json.dumps(evidence or {}, sort_keys=True),
            0,
            None,
            "startup_inventory",
            True,
        )
        self.records.intent(record, at=datetime.now(UTC).isoformat())

    def _database_inventory(self) -> None:
        queries = (
            ("runs", f"state NOT IN ({TERMINAL})", "id", "state"),
            (
                "planning_runs",
                "phase NOT IN ('complete','rejected','cancelled','interrupted')",
                "run_id",
                "phase",
            ),
            ("planning_operations", "state='intent'", "id", "kind"),
            ("run_syntheses", "state='pending'", "run_id", "state"),
            ("tasks", f"state NOT IN ({TERMINAL},'blocked')", "id", "state"),
            ("start_requests", "response IS NULL", "id", "'unfinished'"),
            ("dispatch_reservations", "state!='released' OR cleanup_uncertain=1", "id", "state"),
            ("coordinator_work", "released=0 OR cleanup_uncertain=1", "id", "kind"),
            (
                "coordinators",
                "ownership_lost=1 OR run_id IN "
                f"(SELECT id FROM runs WHERE state NOT IN ({TERMINAL}))",
                "run_id",
                "'owner_lost'",
            ),
            ("attempts", "1", "id", "state"),
            ("sessions", "1", "id", "state"),
            ("workspaces", "1", "id", "'prepared'"),
            ("input_requests", "status='pending'", "id", "status"),
            ("inspection_requests", "status='pending'", "id", "status"),
            ("coordinator_requests", "resolved=0", "id", "'pending'"),
            ("input_deliveries", "state!='acknowledged'", "request_id", "state"),
            ("integrations", "state IN ('preparing','running','interrupted')", "run_id", "state"),
            ("integration_steps", "state IN ('intent','interrupted')", "id", "state"),
            ("run_validations", "state IN ('running','interrupted')", "run_id", "state"),
            (
                "combined_check_results",
                "json_extract(evidence,'$.reason')='check_running' OR "
                "json_extract(evidence,'$.cleanup_confirmed') IS NOT 1",
                "run_id || ':' || position",
                "COALESCE(json_extract(evidence,'$.reason'),'recorded')",
            ),
        )
        for table, condition, key, phase in queries:
            for row in self.db.connection.execute(
                f"SELECT *,{key} AS recovery_identity,{phase} AS recovery_phase "
                f"FROM {table} WHERE {condition} ORDER BY rowid"
            ):
                data = dict(row)
                identity = str(data["recovery_identity"])
                run_id = data.get("run_id", identity if table == "runs" else None)
                attempt_id = data.get("attempt_id", identity if table == "attempts" else None)
                session_id = identity if table == "sessions" else data.get("session_id")
                task_id = data.get("task_id")
                if table == "input_deliveries":
                    session = self.db.connection.execute(
                        "SELECT * FROM sessions WHERE id=?", (session_id,)
                    ).fetchone()
                    if session:
                        run_id, task_id, attempt_id = (
                            session["run_id"],
                            session["task_id"],
                            session["attempt_id"],
                        )
                if table == "workspaces" and self._confirmed(attempt_id):
                    terminal = self.db.connection.execute(
                        f"SELECT 1 FROM attempts WHERE id=? AND state IN ({TERMINAL})",
                        (attempt_id,),
                    ).fetchone()
                    if terminal:
                        continue  # Retained accepted workspace, no unfinished preparation.
                evidence: dict[str, object] = {
                    name: data[name]
                    for name in (
                        "role",
                        "envelope_digest",
                        "accepted_graph_digest",
                        "accepted_proposal_id",
                        "revision",
                        "evidence",
                        "checkpoint",
                        "previous_checkpoint",
                        "resulting_commit",
                        "evidence_path",
                        "cleanup_uncertain",
                        "outcome",
                        "workspace_path",
                        "path",
                        "branch",
                    )
                    if name in data
                }
                if table == "sessions":
                    process = self.store.sessions.get(UUID(identity)).process
                    if process is not None:
                        evidence["native_process"] = abandoned_process_evidence(process)
                self._intent(
                    table,
                    identity,
                    data["recovery_phase"],
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    session_id=session_id,
                    previous_owner_id=data.get("owner_id"),
                    evidence=evidence,
                )
        for row in self.db.connection.execute(
            "SELECT s.id,s.run_id,s.task_id,s.attempt_id,s.session_id FROM events s "
            "WHERE s.kind='validation_started' AND NOT EXISTS "
            "(SELECT 1 FROM events f WHERE f.attempt_id=s.attempt_id "
            "AND f.kind='validation_finished') ORDER BY s.id"
        ):
            self._intent(
                "validation",
                str(row["id"]),
                "started",
                run_id=row["run_id"],
                task_id=row["task_id"],
                attempt_id=row["attempt_id"],
                session_id=row["session_id"],
            )

    def _children(self, path: Path) -> Iterator[Path]:
        try:
            if not path.exists() and not path.is_symlink():
                return
            require_private(path, directory=True)
            yield from sorted(path.iterdir())
        except (OSError, ValueError):
            self._intent(
                "filesystem_inventory",
                str(path.relative_to(self.db.state_dir)),
                "unreadable_or_foreign",
            )

    def _journal(self, path: Path, kind: str, **bindings: str | None) -> None:
        reference = str(path.relative_to(self.db.state_dir))
        evidence: dict[str, object] = {"path": reference}
        phase = "unreadable_or_malformed"
        try:
            for parent in reversed(path.relative_to(self.db.state_dir).parents):
                require_private(self.db.state_dir / parent, directory=True)
            require_private(path, directory=False)
            with path.open("rb") as stream:
                raw = stream.read(65537)
            if len(raw) > 65536:
                raise ValueError("journal exceeds inventory bound")
            evidence["sha256"] = hashlib.sha256(raw).hexdigest()
            value = json.loads(raw)
            if not isinstance(value, dict):
                raise ValueError("journal must be an object")
            observed = value.get("state" if kind == "container_journal" else "status")
            if not isinstance(observed, str) or len(observed) > 64:
                raise ValueError("invalid journal phase")
            phase = observed
            if kind == "container_journal" and value.get("version") in (1, 2):
                evidence["command_cleanup_uncertain"] = value.get("command_cleanup_uncertain")
        except (OSError, ValueError, RecursionError):
            pass
        # Journal content is diagnostic only, never authority for resource bindings.
        self._intent(kind, reference, phase, evidence=evidence, **bindings)

    def _filesystem_inventory(self) -> None:
        for scope in self._children(self.db.state_dir / "containers"):
            session = self.db.connection.execute(
                "SELECT run_id,task_id,attempt_id,id AS session_id FROM sessions WHERE id=?",
                (scope.name,),
            ).fetchone()
            bindings = dict(session) if session else {}
            # Probe journals are nested scopes with independent ownership evidence.
            try:
                require_private(scope, directory=True)
                found = False

                def failed_walk(error: OSError) -> None:
                    raise error

                for root, directories, files in os.walk(
                    scope, followlinks=False, onerror=failed_walk
                ):
                    directories[:] = [name for name in directories if name != "docker-config"]
                    for name in directories:
                        require_private(Path(root) / name, directory=True)
                    if "scope.json" in files:
                        found = True
                        self._journal(Path(root) / "scope.json", "container_journal", **bindings)
                if not found:
                    self._intent(
                        "container_journal",
                        str(scope.relative_to(self.db.state_dir)),
                        "journal_missing",
                        **bindings,
                    )
            except (OSError, ValueError):
                self._intent(
                    "filesystem_inventory",
                    str(scope.relative_to(self.db.state_dir)),
                    "unreadable_or_foreign",
                    **bindings,
                )
        for run in self._children(self.db.state_dir / "runs"):
            try:
                require_private(run, directory=True)
            except (OSError, ValueError):
                self._intent(
                    "filesystem_inventory",
                    str(run.relative_to(self.db.state_dir)),
                    "unreadable_or_foreign",
                )
                continue
            known_run = self.db.connection.execute(
                "SELECT id FROM runs WHERE id=?", (run.name,)
            ).fetchone()
            if not known_run:
                self._intent(
                    "workspace_directory",
                    str(run.relative_to(self.db.state_dir)),
                    "orphan_run_directory",
                )
            for attempt in self._children(run / "attempts"):
                try:
                    require_private(attempt, directory=True)
                except (OSError, ValueError):
                    self._intent(
                        "filesystem_inventory",
                        str(attempt.relative_to(self.db.state_dir)),
                        "unreadable_or_foreign",
                    )
                    continue
                row = self.db.connection.execute(
                    "SELECT a.run_id,a.task_id,a.id AS attempt_id,s.id AS session_id,a.state "
                    "FROM attempts a LEFT JOIN sessions s ON s.attempt_id=a.id WHERE a.id=?",
                    (attempt.name,),
                ).fetchone()
                if row and row["state"] in {"succeeded", "failed", "cancelled", "interrupted"}:
                    if self._confirmed(row["attempt_id"]):
                        continue
                bindings = (
                    {key: row[key] for key in ("run_id", "task_id", "attempt_id", "session_id")}
                    if row
                    else {"run_id": run.name}
                    if known_run
                    else {}
                )
                self._intent(
                    "workspace_directory",
                    str(attempt.relative_to(self.db.state_dir)),
                    "partial_or_retained",
                    **bindings,
                )
                self._journal(attempt / "metadata" / "setup.json", "workspace_journal", **bindings)

    def startup(self) -> bool:
        """Caller holds the exclusive state-directory lock throughout this operation."""
        if self.db.connection.in_transaction:
            raise ValueError("startup inventory requires independent committed transactions")
        with self.db.transaction() as connection:
            connection.execute(
                "INSERT INTO supervisor_instances(id,started_at) VALUES(?,?)",
                (self.supervisor_id, datetime.now(UTC).isoformat()),
            )
        # A retry authorization is evidence, never a replacement supervisor's queue.
        with self.db.transaction():
            pending = self.db.connection.execute(
                "SELECT run_id,task_id FROM startup_retries WHERE state='authorized'"
            ).fetchall()
            self.db.connection.execute(
                "UPDATE startup_retries SET state='abandoned' WHERE state='authorized'"
            )
            for retry in pending:
                self.store.events.append(
                    Observation(
                        EventScope(UUID(retry["run_id"]), UUID(retry["task_id"])),
                        Diagnostic(
                            "startup_retry_abandoned", "Supervisor loss forbids deferred retry"
                        ),
                        datetime.now(UTC),
                        EventSource.ENGINE,
                    )
                )
        self._database_inventory()
        self._filesystem_inventory()
        self.restore_requests()
        # An intent surviving a second crash is completed using the saved evidence.
        for record in self.records.pending():
            outcome, reason, hold = decision(record)
            self.records.decide(
                record,
                outcome,
                reason=reason,
                hold=hold,
                supervisor_id=self.supervisor_id,
                at=datetime.now(UTC).isoformat(),
            )
        with self.db.transaction() as connection:
            connection.execute(
                "UPDATE supervisor_instances SET inventory_completed_at=? WHERE id=?",
                (datetime.now(UTC).isoformat(), self.supervisor_id),
            )
        return self.records.has_holds()

    def restore_requests(self) -> None:
        """Invalidate routes through durable overlays; retain original decisions/claims.

        A surviving supervisor never calls this method on observer disconnect.
        No response content is read, reconstructed, or delivered here.
        """
        for row in self.db.connection.execute(
            "SELECT id FROM recovery_records WHERE resource_kind IN "
            "('input_requests','inspection_requests','coordinator_requests','input_deliveries')"
        ).fetchall():
            record = self.records.get(row[0])
            key = "request_id" if record.resource_kind == "input_deliveries" else "id"
            request = self.db.connection.execute(
                f"SELECT * FROM {record.resource_kind} WHERE {key}=?", (record.resource_id,)
            ).fetchone()
            if request is None:
                continue
            data = dict(request)
            metadata: dict[str, object] = {
                "stale_claim": data.get(
                    "input_owner_id", data.get("owner_id", data.get("claim_owner"))
                ),
                "inspected_cursor": data.get("inspected_cursor"),
                "decision": data.get("decision"),
                "decision_owner_id": data.get("decision_owner_id"),
            }
            delivery = self.db.connection.execute(
                "SELECT state FROM input_deliveries WHERE request_id=?", (record.resource_id,)
            ).fetchone()
            if delivery:
                metadata["delivery"] = (
                    "acknowledged"
                    if delivery[0] == "acknowledged"
                    else "delivery_uncertain_never_replay"
                )
            self.records.restore_request(
                record, metadata, supervisor_id=self.supervisor_id, at=datetime.now(UTC).isoformat()
            )

    def _attempt_clean(self, attempt_id: str | None) -> bool:
        if attempt_id is None:
            return False
        if self._confirmed(attempt_id):
            return True
        scopes = self.db.connection.execute(
            "SELECT cleanup,evidence FROM recovery_records "
            "WHERE resource_kind='container_journal' AND attempt_id=?",
            (attempt_id,),
        ).fetchall()
        return bool(scopes) and all(
            row["cleanup"] == "confirmed"
            and json.loads(row["evidence"]).get("cleanup_verified", {}).get("absent") is True
            for row in scopes
        )

    def reconcile(
        self, identity: str, expected_revision: int, *, config: AppConfig | None = None
    ) -> RecoveryRecord:
        """Resolve one exact inventory item; acknowledgement cannot waive cleanup."""
        if type(expected_revision) is not int or expected_revision < 0:
            raise ValueError("invalid recovery revision")
        record = self.records.get(identity)
        saved = json.loads(record.evidence).get("resolution")
        if saved and saved["expected_revision"] == expected_revision:
            return record
        if record.revision != expected_revision:
            raise StaleRecord("recovery revision changed")
        if saved:
            return record
        kind = record.resource_kind
        cleanup = record.cleanup
        verification: dict[str, object] = {}
        if kind == "container_journal" and record.hold and config is not None:
            self.reconcile_containers(config, identity=identity)
            record = self.records.get(identity)
        requests = {
            "input_requests",
            "inspection_requests",
            "coordinator_requests",
            "input_deliveries",
        }
        if kind in requests:
            if not json.loads(record.evidence).get("request_loss"):
                raise ValueError("request restoration is incomplete")
            cleanup = CleanupState.NOT_APPLICABLE
        elif kind in {"attempts", "sessions", "dispatch_reservations"}:
            if not self._attempt_clean(record.attempt_id):
                raise ValueError("process cleanup remains unverified")
            cleanup = CleanupState.CONFIRMED
            verification["verified_attempt_cleanup"] = record.attempt_id
        elif kind in {"workspaces", "workspace_directory", "workspace_journal"}:
            if not self._attempt_clean(record.attempt_id):
                raise ValueError("process cleanup remains unverified")
            workspace = self.db.connection.execute(
                "SELECT id FROM workspaces WHERE attempt_id=?", (record.attempt_id,)
            ).fetchone()
            if not workspace:
                raise ValueError("workspace ownership remains unverified")
            verification = inspect_workspace(self.store, workspace[0])
            verification["verified_attempt_cleanup"] = record.attempt_id
            cleanup = CleanupState.CONFIRMED
        elif kind in {"planning_operations", "run_syntheses"}:
            # Capture, validation and acceptance own no process; role attempts hold separately.
            cleanup = CleanupState.NOT_APPLICABLE
        elif kind in {"runs", "tasks", "coordinators", "planning_runs"}:
            # Logical records release last; they never authorize uncertain execution.
            if self.db.connection.execute(
                "SELECT 1 FROM recovery_records WHERE run_id=? AND hold=1 "
                "AND resource_kind NOT IN ('runs','tasks','coordinators','planning_runs') LIMIT 1",
                (record.run_id,),
            ).fetchone():
                raise ValueError("resolve operation and cleanup holds first")
            cleanup = CleanupState.NOT_APPLICABLE
        elif kind == "coordinator_work":
            work = self.db.connection.execute(
                "SELECT released,cleanup_uncertain FROM coordinator_work WHERE id=?",
                (record.resource_id,),
            ).fetchone()
            if not work or not work["released"] or work["cleanup_uncertain"]:
                raise ValueError("coordinator operation cleanup remains unverified")
            cleanup = CleanupState.CONFIRMED
            verification["released_operation"] = record.resource_id
        elif kind in {"validation", "run_validations", "combined_check_results"}:
            if kind == "validation":
                operations = self.db.connection.execute(
                    "SELECT w.* FROM coordinator_work w JOIN dispatch_reservations d "
                    "ON d.id=w.dispatch_id WHERE d.attempt_id=? "
                    "AND w.kind IN ('validation','git')",
                    (record.attempt_id,),
                ).fetchall()
            else:
                operations = self.db.connection.execute(
                    "SELECT * FROM coordinator_work WHERE run_id=? AND dispatch_id IS NULL "
                    "AND kind IN ('validation','git')",
                    (record.run_id,),
                ).fetchall()
            if {row["kind"] for row in operations} != {"validation", "git"} or any(
                not row["released"] or row["cleanup_uncertain"] for row in operations
            ):
                raise ValueError("validation operation cleanup remains unverified")
            if kind == "validation":
                if not self._attempt_clean(record.attempt_id):
                    raise ValueError("client cleanup remains unverified")
                workspace = self.db.connection.execute(
                    "SELECT id FROM workspaces WHERE attempt_id=?",
                    (record.attempt_id,),
                ).fetchone()
                if not workspace:
                    raise ValueError("workspace ownership remains unverified")
                verification = inspect_workspace(self.store, workspace[0])
            else:
                assert record.run_id is not None
                verification = inspect_integration(self.store, record.run_id)
            verification["released_operations"] = [row["id"] for row in operations]
            cleanup = CleanupState.CONFIRMED
        elif kind in {"integrations", "integration_steps"}:
            # Git effects and process cleanup are separate evidence requirements.
            operations = self.db.connection.execute(
                "SELECT released,cleanup_uncertain FROM coordinator_work "
                "WHERE run_id=? AND kind='git'",
                (record.run_id,),
            ).fetchall()
            if not operations or any(not row[0] or row[1] for row in operations):
                raise ValueError("integration operation cleanup remains unverified")
            assert record.run_id is not None
            verification = inspect_integration(self.store, record.run_id)
            cleanup = CleanupState.CONFIRMED
        elif kind == "start_requests":
            # No admitted graph means no execution route was created by this request.
            if self.db.connection.execute(
                "SELECT 1 FROM run_submissions WHERE request_id=?", (record.resource_id,)
            ).fetchone():
                raise ValueError("admitted graph requires operation reconciliation")
            cleanup = CleanupState.NOT_APPLICABLE
        elif kind == "container_journal" and record.cleanup is CleanupState.CONFIRMED:
            cleanup = CleanupState.CONFIRMED
            verification = json.loads(record.evidence).get("cleanup_verified", {})
        else:
            # Native check/Git operations have no restorable process capability.
            raise ValueError("independently verified cleanup or ownership evidence required")
        with self.db.transaction():
            resolved = self.records.resolve(
                record,
                supervisor_id=self.supervisor_id,
                at=datetime.now(UTC).isoformat(),
                request_revision=expected_revision,
                cleanup=cleanup,
                verification=verification,
            )
            if kind == "start_requests":
                self.db.connection.execute(
                    "UPDATE start_requests SET response=? WHERE id=? AND response IS NULL",
                    (
                        json.dumps(
                            {
                                "version": 1,
                                "id": record.resource_id,
                                "error": "reconciliation_required",
                            }
                        ),
                        record.resource_id,
                    ),
                )
            # Retire only logical run state; original attempts, results and checkpoints
            # remain evidence. No graph can be resumed from these records.
            if (
                record.run_id
                and not self.db.connection.execute(
                    "SELECT 1 FROM recovery_records WHERE run_id=? AND hold=1 LIMIT 1",
                    (record.run_id,),
                ).fetchone()
            ):
                from ai_orchestrator.domain.states import RunState

                run = self.store.runs.get(UUID(record.run_id))
                if run.state.value not in {"succeeded", "failed", "cancelled", "interrupted"}:
                    self.store.runs._replace(run, replace(run, state=RunState.INTERRUPTED))
                    PlanningRepository(self.db).close(run.id, RunPhase.INTERRUPTED)
            return resolved

    def reconcile_containers(self, config: AppConfig, *, identity: str | None = None) -> None:
        """Owner-only cleanup after inventory; current registration must match durable profile.

        Failed verification leaves durable intent and the hold intact. No inspection
        endpoint calls this path, and it never adopts sessions or restarts work.
        """
        if self.db.connection.in_transaction:
            raise ValueError("cleanup requires independent committed transactions")
        registered = {client.id: client for client in config.clients}
        rows = self.db.connection.execute(
            "SELECT id FROM recovery_records WHERE resource_kind='container_journal' "
            "AND hold=1 AND outcome IS NOT NULL AND (? IS NULL OR id=?) ORDER BY rowid",
            (identity, identity),
        ).fetchall()
        for row in rows:
            record = self.records.get(row[0])
            if not record.session_id or not record.attempt_id:
                continue
            try:
                session = self.store.sessions.get(UUID(record.session_id))
                attempt = self.store.attempts.get(UUID(record.attempt_id))
                profile = self.store.profiles.get(attempt.profile_id)
                workspace = self.store.workspaces.get(attempt.workspace_id)
                if (
                    session.owner != attempt.owner
                    or workspace.owner != attempt.owner
                    or str(attempt.owner.run_id) != record.run_id
                    or str(attempt.owner.task_id) != record.task_id
                    or profile.id not in registered
                    or registered[profile.id].resolve(config.base_dir) != profile
                    or profile.container is None
                ):
                    continue
                evidence = json.loads(record.evidence)
                directory = self.db.paths.root / record.resource_id
                if directory.name != "scope.json":
                    continue
                parts = directory.relative_to(self.db.paths.root).parts
                if len(parts) < 3 or parts[:2] != ("containers", record.session_id):
                    continue
                expected_workspace = (
                    self.db.paths.root
                    / "runs"
                    / record.run_id
                    / "attempts"
                    / record.attempt_id
                    / "workspace"
                )
                if workspace.path != expected_workspace:
                    continue
                scope = AbandonedContainerScope(
                    profile.executable,
                    profile.container,
                    directory.parent,
                    workspace.path,
                    state_dir=self.db.paths.root,
                    expected_digest=evidence["sha256"],
                    saved_container_id=evidence.get("cleanup_target", {}).get("container_id"),
                )
                record = self.records.container_cleanup(
                    record,
                    supervisor_id=self.supervisor_id,
                    at=datetime.now(UTC).isoformat(),
                )
                scope.discover()
                if scope.container_id is not None:
                    record = self.records.container_cleanup(
                        record,
                        supervisor_id=self.supervisor_id,
                        at=datetime.now(UTC).isoformat(),
                        target={"engine_id": scope.engine_id, "container_id": scope.container_id},
                    )
                if scope.close():
                    self.records.container_cleanup(
                        record,
                        supervisor_id=self.supervisor_id,
                        at=datetime.now(UTC).isoformat(),
                        verified={
                            "engine_id": scope.engine_id,
                            "container_id": scope.container_id,
                            "journal_sha256": scope.journal_digest,
                            "absent": True,
                        },
                    )
            except (OSError, ValueError, KeyError, ContainerError):
                continue  # Missing, contradictory, foreign, or changed evidence retains the hold.

    def inspect_git_effects(self) -> None:
        """Preserve partial Git effects independently of execution cleanup."""
        if self.db.connection.in_transaction:
            raise ValueError("Git inspection requires independent committed transactions")
        for row in self.db.connection.execute(
            "SELECT id FROM recovery_records "
            "WHERE resource_kind IN ('integrations','workspaces') AND hold=1"
        ).fetchall():
            record = self.records.get(row[0])
            assert record.run_id is not None
            try:
                evidence = (
                    inspect_integration(self.store, record.run_id)
                    if record.resource_kind == "integrations"
                    else inspect_workspace(self.store, record.resource_id)
                )
            except (OSError, ValueError, KeyError, TypeError, RecursionError):
                evidence = {
                    "classification": "ownership_or_content_unverified",
                    "validation": "incomplete_not_rerun",
                }
            self.records.observe_git(
                record, evidence, supervisor_id=self.supervisor_id, at=datetime.now(UTC).isoformat()
            )
