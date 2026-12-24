"""Intent/completion journals with compare-and-set recovery decisions."""

import json
import sqlite3
from dataclasses import asdict

from ai_orchestrator.domain.recovery import CleanupState, RecoveryOutcome, RecoveryRecord
from ai_orchestrator.domain.states import SubmissionState

from .database import Database
from .repositories import StaleRecord


def _record(row: sqlite3.Row) -> RecoveryRecord:
    data = dict(row)
    data.pop("payload_version")
    data["submission"] = SubmissionState(data["submission"])
    data["cleanup"] = CleanupState(data["cleanup"])
    data["outcome"] = RecoveryOutcome(data["outcome"]) if data["outcome"] else None
    data["hold"] = bool(data["hold"])
    return RecoveryRecord(**data)


class RecoveryRepository:
    def __init__(self, db: Database) -> None:
        self.db = db

    def get(self, identity: str) -> RecoveryRecord:
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE id=?", (identity,)
        ).fetchone()
        if row is None:
            raise KeyError(identity)
        return _record(row)

    def intent(self, record: RecoveryRecord, *, at: str) -> RecoveryRecord:
        with self.db.transaction() as connection:
            values = asdict(record)
            columns = ",".join(values)
            marks = ",".join("?" for _ in values)
            inserted = connection.execute(
                f"INSERT INTO recovery_records(payload_version,{columns}) VALUES(1,{marks}) "
                "ON CONFLICT(resource_kind,resource_id) DO NOTHING",
                tuple(values.values()),
            ).rowcount
            if inserted:
                connection.execute(
                    "INSERT INTO recovery_events(recovery_id,revision,supervisor_id,kind,reason,"
                    "observed_at) VALUES(?,0,?,'intent',?,?)",
                    (record.id, record.supervisor_id, record.reason, at),
                )
            row = connection.execute(
                "SELECT * FROM recovery_records WHERE resource_kind=? AND resource_id=?",
                (record.resource_kind, record.resource_id),
            ).fetchone()
            assert row is not None
            return _record(row)

    def decide(
        self,
        record: RecoveryRecord,
        outcome: RecoveryOutcome,
        *,
        reason: str,
        hold: bool,
        supervisor_id: str,
        at: str,
    ) -> RecoveryRecord:
        with self.db.transaction() as connection:
            current = self.get(record.id)
            if current.outcome is not None:
                return current
            if current.revision != record.revision:
                raise StaleRecord("recovery revision changed")
            changed = connection.execute(
                "UPDATE recovery_records SET outcome=?,reason=?,hold=?,revision=revision+1 "
                "WHERE id=? AND revision=? AND outcome IS NULL",
                (outcome, reason, hold, record.id, record.revision),
            ).rowcount
            if changed != 1:
                raise StaleRecord("recovery decision changed")
            connection.execute(
                "INSERT INTO recovery_events(recovery_id,revision,supervisor_id,kind,outcome,"
                "reason,observed_at) VALUES(?,?,?,'decision',?,?,?)",
                (record.id, record.revision + 1, supervisor_id, outcome, reason, at),
            )
            return self.get(record.id)

    def pending(self) -> list[RecoveryRecord]:
        return [
            _record(row)
            for row in self.db.connection.execute(
                "SELECT * FROM recovery_records WHERE outcome IS NULL ORDER BY rowid"
            )
        ]

    def has_holds(self) -> bool:
        return (
            self.db.connection.execute(
                "SELECT 1 FROM recovery_records WHERE hold=1 OR outcome IS NULL LIMIT 1"
            ).fetchone()
            is not None
        )

    def inspect(self, *, run_id: str | None = None, after: str = "") -> dict[str, object]:
        rows = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE id>? AND (? IS NULL OR run_id=?) "
            "ORDER BY id LIMIT 65",
            (after, run_id, run_id),
        ).fetchall()
        # Evidence files can be large; their inventory references/digests are bounded.
        records: list[dict[str, object]] = []
        size = 0
        for row in rows[:64]:
            item = asdict(_record(row))
            size += len(json.dumps(item, ensure_ascii=True).encode())
            if size > 128 * 1024:
                break
            records.append(item)
        return {
            "records": records,
            "has_more": len(rows) > len(records),
            "next_cursor": records[-1]["id"] if records else after,
            "hold_count": self.db.connection.execute(
                "SELECT count(*) FROM recovery_records WHERE hold=1 OR outcome IS NULL"
            ).fetchone()[0],
        }

    def container_cleanup(
        self,
        record: RecoveryRecord,
        *,
        supervisor_id: str,
        at: str,
        verified: dict[str, object] | None = None,
        target: dict[str, object] | None = None,
    ) -> RecoveryRecord:
        """Persist intent before I/O, then CAS verified completion without changing outcome.

        This internal boundary only releases the exact container journal hold. It
        cannot waive native process, workspace, input, or coordinator uncertainty.
        """
        if record.resource_kind != "container_journal" or record.outcome is None:
            raise ValueError("cleanup requires a decided container inventory record")
        with self.db.transaction() as connection:
            current = self.get(record.id)
            if current.cleanup is CleanupState.CONFIRMED and not current.hold:
                return current
            if current.revision != record.revision:
                raise StaleRecord("cleanup revision changed")
            evidence = json.loads(current.evidence)
            if target is not None and evidence.get("cleanup_target") == target:
                return current
            if verified is None and target is None and evidence.get("cleanup_intent"):
                return current
            if (verified is not None or target is not None) and not evidence.get("cleanup_intent"):
                raise ValueError("cleanup completion requires durable intent")
            reason = (
                "container_cleanup_verified" if verified is not None else "container_cleanup_intent"
            )
            if target is not None:
                if evidence.get("cleanup_target") is not None:
                    raise ValueError("verified cleanup identity changed")
                evidence["cleanup_target"] = target
                reason = "container_cleanup_identity_verified"
            elif verified is None:
                evidence["cleanup_intent"] = {"journal_sha256": evidence.get("sha256")}
            else:
                evidence["cleanup_verified"] = verified
            connection.execute(
                "UPDATE recovery_records SET evidence=?,cleanup=?,hold=?,reason=?,"
                "revision=revision+1 "
                "WHERE id=? AND revision=?",
                (
                    json.dumps(evidence, sort_keys=True),
                    CleanupState.CONFIRMED if verified is not None else current.cleanup,
                    False if verified is not None else current.hold,
                    reason,
                    current.id,
                    current.revision,
                ),
            )
            connection.execute(
                "INSERT INTO recovery_events(recovery_id,revision,supervisor_id,kind,outcome,"
                "reason,observed_at,evidence) VALUES(?,?,?,'decision',?,?,?,?)",
                (
                    current.id,
                    current.revision + 1,
                    supervisor_id,
                    current.outcome,
                    reason,
                    at,
                    json.dumps(
                        target
                        if target is not None
                        else verified
                        if verified is not None
                        else evidence["cleanup_intent"],
                        sort_keys=True,
                    ),
                ),
            )
            return self.get(current.id)

    def observe_git(
        self, record: RecoveryRecord, evidence: dict[str, object], *, supervisor_id: str, at: str
    ) -> RecoveryRecord:
        """Append a read-only Git classification; never change outcomes or holds."""
        with self.db.transaction() as connection:
            current = self.get(record.id)
            if current.revision != record.revision:
                raise StaleRecord("Git observation revision changed")
            saved = json.loads(current.evidence)
            if saved.get("git_verification") == evidence:
                return current
            saved["git_verification"] = evidence
            connection.execute(
                "UPDATE recovery_records SET evidence=?,revision=revision+1 "
                "WHERE id=? AND revision=?",
                (json.dumps(saved, sort_keys=True), current.id, current.revision),
            )
            connection.execute(
                "INSERT INTO recovery_events(recovery_id,revision,supervisor_id,kind,outcome,"
                "reason,observed_at,evidence) "
                "VALUES(?,?,?,'decision',?,'git_effects_inspected',?,?)",
                (
                    current.id,
                    current.revision + 1,
                    supervisor_id,
                    current.outcome,
                    at,
                    json.dumps(evidence, sort_keys=True),
                ),
            )
            return self.get(current.id)
