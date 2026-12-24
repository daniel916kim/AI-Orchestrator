"""Startup inventory under supervisor ownership; never execute, adopt, or replay work.

Recovery outcomes supplement the original lifecycle records. In particular an
interrupted decision cannot turn an accepted result into a failure or success.
External evidence is read before each short database intent transaction.
"""

import hashlib
import json
import os
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from ai_orchestrator.domain.recovery import CleanupState, RecoveryOutcome, RecoveryRecord
from ai_orchestrator.domain.states import SubmissionState
from ai_orchestrator.storage.paths import require_private
from ai_orchestrator.storage.recovery import RecoveryRepository
from ai_orchestrator.storage.repositories import Store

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
        if attempt_id:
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
                self._intent(
                    table,
                    identity,
                    data["recovery_phase"],
                    run_id=run_id,
                    task_id=task_id,
                    attempt_id=attempt_id,
                    session_id=session_id,
                    previous_owner_id=data.get("owner_id"),
                    evidence={
                        name: data[name]
                        for name in (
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
                    },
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
            if kind == "container_journal" and value.get("version") == 1:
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
        self._database_inventory()
        self._filesystem_inventory()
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
