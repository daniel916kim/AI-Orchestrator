"""Supervisor-owned uncertainty and input delivery metadata, with no response content."""

from dataclasses import dataclass
from uuid import UUID, uuid4

from ai_orchestrator.domain.events import Diagnostic, EventScope, EventSource, Observation
from ai_orchestrator.domain.models import AttemptRef
from ai_orchestrator.domain.states import AttemptState, ProcessState
from ai_orchestrator.storage.repositories import StaleRecord, Store


@dataclass(frozen=True, slots=True)
class InspectionRequest:
    id: UUID
    owner: AttemptRef
    session_id: UUID
    reason: str
    evidence_cursor: int
    status: str
    owner_id: UUID | None


class Inspections:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.db = store.db

    def get(self, identifier: UUID) -> InspectionRequest:
        row = self.db.connection.execute(
            "SELECT * FROM inspection_requests WHERE id=?", (str(identifier),)
        ).fetchone()
        if row is None:
            raise KeyError(identifier)
        return InspectionRequest(
            UUID(row["id"]),
            AttemptRef(UUID(row["run_id"]), UUID(row["task_id"]), UUID(row["attempt_id"])),
            UUID(row["session_id"]),
            row["reason"],
            row["evidence_cursor"],
            row["status"],
            UUID(row["owner_id"]) if row["owner_id"] else None,
        )

    def current(self, session_id: UUID) -> InspectionRequest | None:
        from ai_orchestrator.storage.recovery import require_live_request

        row = self.db.connection.execute(
            "SELECT id FROM inspection_requests WHERE session_id=? AND status='pending'",
            (str(session_id),),
        ).fetchone()
        if row:
            try:
                require_live_request(self.db, "inspection_requests", row[0])
            except StaleRecord:
                return None
        return self.get(UUID(row[0])) if row else None

    def cursor(self, session_id: UUID) -> int:
        return int(
            self.db.connection.execute(
                "SELECT coalesce(max(id),0) FROM events WHERE session_id=?", (str(session_id),)
            ).fetchone()[0]
        )

    def event(self, request: InspectionRequest, code: str, *, operator: bool = False) -> None:
        from datetime import UTC, datetime

        self.store.events.append(
            Observation(
                EventScope.for_attempt(request.owner, request.session_id),
                Diagnostic(code, f"Inspection request {request.id}: {request.reason}"),
                datetime.now(UTC),
                EventSource.OPERATOR if operator else EventSource.ENGINE,
            )
        )

    def open(
        self, owner: AttemptRef, session_id: UUID, reason: str, *, live: bool
    ) -> InspectionRequest:
        with self.db.transaction():
            current = self.current(session_id)
            if current is not None:
                return current
            identifier = uuid4()
            self.db.connection.execute(
                "INSERT INTO inspection_requests "
                "(id,run_id,task_id,attempt_id,session_id,reason,evidence_cursor,status) "
                "VALUES (?,?,?,?,?,?,?,?)",
                (
                    str(identifier),
                    str(owner.run_id),
                    str(owner.task_id),
                    str(owner.attempt_id),
                    str(session_id),
                    reason,
                    self.cursor(session_id),
                    "pending" if live else "closed",
                ),
            )
            request = self.get(identifier)
            self.event(request, "inspection_opened" if live else "inspection_unavailable")
            return request

    def active(self, identifier: UUID, owner: AttemptRef, session_id: UUID) -> InspectionRequest:
        from ai_orchestrator.storage.recovery import require_live_request

        require_live_request(self.db, "inspection_requests", str(identifier))
        request = self.get(identifier)
        attempt = self.store.attempts.get(owner.attempt_id)
        session = self.store.sessions.get(session_id)
        if (
            request.owner != owner
            or request.session_id != session_id
            or request.status != "pending"
            or attempt.state is not AttemptState.WAITING_FOR_INSPECTION
            or session.state is not ProcessState.RUNNING
        ):
            raise ValueError("inspection is stale or belongs to another execution")
        return request

    def claim(
        self, identifier: UUID, owner: AttemptRef, session_id: UUID, operator: UUID
    ) -> InspectionRequest:
        with self.db.transaction():
            request = self.active(identifier, owner, session_id)
            if request.owner_id is not None:
                raise ValueError("inspection already claimed")
            self.db.connection.execute(
                "UPDATE inspection_requests SET owner_id=? WHERE id=?",
                (str(operator), str(identifier)),
            )
            self.event(request, "inspection_claimed", operator=True)
            return self.get(identifier)

    def release(self, identifier: UUID, operator: UUID) -> None:
        from ai_orchestrator.storage.recovery import require_live_request

        require_live_request(self.db, "inspection_requests", str(identifier))
        with self.db.transaction():
            request = self.get(identifier)
            if request.owner_id != operator:
                raise ValueError("inspection is not owned by this attachment")
            self.db.connection.execute(
                "UPDATE inspection_requests SET owner_id=NULL WHERE id=?", (str(identifier),)
            )
            self.event(request, "inspection_released", operator=True)

    def inspected(self, request: InspectionRequest, operator: UUID, cursor: int) -> None:
        from ai_orchestrator.storage.recovery import require_live_request

        require_live_request(self.db, "inspection_requests", str(request.id))
        if (
            request.owner_id is None
            or not isinstance(operator, UUID)
            or request.owner_id != operator
            or type(cursor) is not int
            or not request.evidence_cursor <= cursor <= self.cursor(request.session_id)
            or (
                cursor != 0
                and not self.db.connection.execute(
                    "SELECT 1 FROM events WHERE id=? AND session_id=?",
                    (cursor, str(request.session_id)),
                ).fetchone()
            )
        ):
            raise ValueError("inspection needs its owner and a valid evidence cursor")

    def resolve(self, request: InspectionRequest, decision: str, cursor: int) -> None:
        self.db.connection.execute(
            "UPDATE inspection_requests SET status='resolved',decision=?,inspected_cursor=?, "
            "decision_owner_id=? "
            "WHERE id=? AND status='pending'",
            (
                decision,
                cursor,
                str(request.owner_id)
                if request.owner_id and decision != "protocol_completion"
                else None,
                str(request.id),
            ),
        )
        self.event(
            request,
            "inspection_resolved",
            operator=decision not in {"protocol_completion", "new_terminal_observation"},
        )

    def close(self, session_id: UUID) -> None:
        request = self.current(session_id)
        if request:
            self.db.connection.execute(
                "UPDATE inspection_requests SET status='closed' WHERE id=?", (str(request.id),)
            )
            self.event(request, "inspection_closed")
