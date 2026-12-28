"""Versioned planning records and exact compare-and-set decisions."""

import sqlite3
from typing import cast
from uuid import UUID

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.planning import RunPhase, bounded_json

from .database import Database
from .repositories import StaleRecord


class PlanningRepository:
    def __init__(self, db: Database) -> None:
        self.db = db

    def get(self, run_id: UUID) -> sqlite3.Row:
        v.identifier(run_id, "run id")
        row = self.db.connection.execute(
            "SELECT * FROM planning_runs WHERE run_id=?", (str(run_id),)
        ).fetchone()
        if row is None:
            raise KeyError("goal run not found")
        return cast(sqlite3.Row, row)

    def proposal(self, run_id: UUID, proposal_id: UUID) -> sqlite3.Row:
        v.identifier(run_id, "run id")
        v.identifier(proposal_id, "proposal id")
        row = self.db.connection.execute(
            "SELECT * FROM plan_proposals WHERE id=? AND run_id=?",
            (str(proposal_id), str(run_id)),
        ).fetchone()
        if row is None:
            raise KeyError("proposal not found in run")
        return cast(sqlite3.Row, row)

    def transition(self, run_id: UUID, phase: RunPhase, revision: int, target: RunPhase) -> None:
        v.enum(phase, RunPhase, "planning phase")
        v.enum(target, RunPhase, "target planning phase")
        v.integer(revision, "planning revision", minimum=0)
        allowed = {
            RunPhase.PLANNING: {RunPhase.PROPOSAL_REVIEW},
            RunPhase.PROPOSAL_REVIEW: {RunPhase.WORKER_EXECUTION, RunPhase.REJECTED},
            RunPhase.WORKER_EXECUTION: {RunPhase.INTEGRATION_VALIDATION, RunPhase.COMPLETE},
            RunPhase.INTEGRATION_VALIDATION: {RunPhase.SYNTHESIS, RunPhase.COMPLETE},
            RunPhase.SYNTHESIS: {RunPhase.COMPLETE},
        }
        if target not in allowed.get(phase, set()) and (
            phase
            in {RunPhase.COMPLETE, RunPhase.REJECTED, RunPhase.CANCELLED, RunPhase.INTERRUPTED}
            or target not in {RunPhase.CANCELLED, RunPhase.INTERRUPTED}
        ):
            raise ValueError("invalid planning phase transition")
        changed = self.db.connection.execute(
            "UPDATE planning_runs SET phase=?,revision=revision+1 "
            "WHERE run_id=? AND phase=? AND revision=?",
            (target.value, str(run_id), phase.value, revision),
        )
        if changed.rowcount != 1:
            raise StaleRecord("planning phase or revision changed")

    def close(self, run_id: UUID, target: RunPhase) -> None:
        """Retire the phase with its run; explicit graphs and closed phases are unchanged."""
        row = self.db.connection.execute(
            "SELECT phase,revision FROM planning_runs WHERE run_id=?", (str(run_id),)
        ).fetchone()
        if row and row["phase"] not in {"complete", "rejected", "cancelled", "interrupted"}:
            self.transition(run_id, RunPhase(row["phase"]), row["revision"], target)

    def intent(self, identity: UUID, run_id: UUID, kind: str, evidence: dict[str, object]) -> None:
        v.identifier(identity, "operation id")
        v.identifier(run_id, "run id")
        payload = bounded_json(evidence).decode()
        row = self.db.connection.execute(
            "SELECT * FROM planning_operations WHERE id=?", (str(identity),)
        ).fetchone()
        if row is not None:
            if (row["run_id"], row["kind"], row["evidence"]) != (str(run_id), kind, payload):
                raise StaleRecord("planning operation identity has different content")
            return
        self.db.connection.execute(
            "INSERT INTO planning_operations VALUES (?,?,1,?,'intent',?)",
            (str(identity), str(run_id), kind, payload),
        )

    def finish(self, identity: UUID, *, failed: bool = False) -> None:
        changed = self.db.connection.execute(
            "UPDATE planning_operations SET state=? WHERE id=? AND state='intent'",
            ("failed" if failed else "completed", str(identity)),
        )
        if changed.rowcount != 1:
            raise StaleRecord("planning operation is no longer pending")
