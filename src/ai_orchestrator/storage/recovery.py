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
