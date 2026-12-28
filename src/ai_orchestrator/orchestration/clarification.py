"""Pre-dispatch task context, independent of live adapter input requests."""

import json
from datetime import datetime
from uuid import UUID, uuid4

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.states import TaskState

from .coordinator import Coordinator
from .workspaces import write_private_json


class Clarifications:
    def __init__(self, coordinator: Coordinator) -> None:
        self.coordinator = coordinator
        self.db = coordinator.db

    def request(self, task_id: UUID, question: str, *, at: datetime) -> UUID:
        v.text(question, "clarification question")
        if len(question.encode()) > 2048:
            raise ValueError("clarification question exceeds limit")
        with self.coordinator._transaction():
            self.coordinator._active()
            task = self.coordinator.store.tasks.get(task_id)
            if task.run_id != self.coordinator.run_id or task.state not in (
                TaskState.PENDING,
                TaskState.READY,
            ):
                raise ValueError("clarification requires an undispatched task in this run")
            if self.db.connection.execute(
                "SELECT 1 FROM dispatch_reservations WHERE task_id=?", (str(task_id),)
            ).fetchone():
                raise ValueError("task already reserved")
            identity = uuid4()
            self.db.connection.execute(
                "INSERT INTO coordinator_requests(id,run_id,task_id,question,created_at) "
                "VALUES (?,?,?,?,?)",
                (str(identity), str(task.run_id), str(task_id), question, at.isoformat()),
            )
            self.db.connection.execute(
                "UPDATE task_gates SET clarification_resolved=0 WHERE task_id=?", (str(task_id),)
            )
            self.coordinator._event(
                "clarification_requested",
                "Task context required; never supply credentials",
                at,
                task_id,
            )
            return identity

    def _pending(self, identity: UUID) -> None:
        from ai_orchestrator.storage.recovery import require_live_request

        require_live_request(self.db, "coordinator_requests", str(identity))
        self.coordinator._active()
        if not self.db.connection.execute(
            "SELECT 1 FROM coordinator_requests r JOIN tasks t ON t.id=r.task_id "
            "WHERE r.id=? AND r.run_id=? AND r.resolved=0 AND t.state IN ('pending','ready')",
            (str(identity), str(self.coordinator.run_id)),
        ).fetchone():
            raise ValueError("stale or foreign clarification")

    def claim(self, identity: UUID, owner: UUID, *, at: datetime) -> None:
        v.identifier(owner, "claim owner")
        with self.coordinator._transaction():
            self._pending(identity)
            changed = self.db.connection.execute(
                "UPDATE coordinator_requests SET claim_owner=?,claimed_at=? WHERE id=? "
                "AND (claim_owner IS NULL OR claim_owner=?)",
                (str(owner), at.isoformat(), str(identity), str(owner)),
            ).rowcount
            if changed != 1:
                raise ValueError("clarification already claimed")
            self.coordinator._event("clarification_claimed", str(identity), at)

    def release(self, identity: UUID, owner: UUID, *, at: datetime) -> None:
        with self.coordinator._transaction():
            self.coordinator._owned()
            changed = self.db.connection.execute(
                "UPDATE coordinator_requests SET claim_owner=NULL,claimed_at=NULL "
                "WHERE id=? AND run_id=? "
                "AND claim_owner=? AND resolved=0",
                (str(identity), str(self.coordinator.run_id), str(owner)),
            ).rowcount
            if changed:
                self.coordinator._event("clarification_released", str(identity), at)

    def respond(self, identity: UUID, owner: UUID, content: str, *, at: datetime) -> None:
        v.text(content, "clarification answer")
        if len(content.encode()) > 4096:
            raise ValueError("clarification answer exceeds limit")
        # One bounded context answer per task. Private storage follows sensitive-input
        # permissions; event payloads deliberately contain no answer or answer digest.
        with self.coordinator._transaction():
            self._pending(identity)
            row = self.db.connection.execute(
                "SELECT task_id FROM coordinator_requests WHERE id=? AND claim_owner=?",
                (str(identity), str(owner)),
            ).fetchone()
            if row is None:
                raise ValueError("stale clarification claim")
            reference = f"clarifications/{identity}/{uuid4()}.json"
            directory = self.db.paths.directory(f"clarifications/{identity}")
            write_private_json(directory / reference.rsplit("/", 1)[1], {"context": content})
            self.db.connection.execute(
                "UPDATE coordinator_requests SET resolved=1,answer_path=?,resolved_at=?,"
                "claim_owner=NULL WHERE id=?",
                (reference, at.isoformat(), str(identity)),
            )
            self.db.connection.execute(
                "UPDATE task_gates SET clarification_resolved=1 WHERE task_id=?", (row[0],)
            )
            self.coordinator._event("clarification_resolved", str(identity), at, UUID(row[0]))

    def context(self, task_id: UUID) -> str:
        row = self.db.connection.execute(
            "SELECT resolved,answer_path FROM coordinator_requests WHERE run_id=? AND task_id=?",
            (str(self.coordinator.run_id), str(task_id)),
        ).fetchone()
        if row is None:
            return ""
        if not row["resolved"]:
            raise ValueError("task clarification remains unresolved")
        from ai_orchestrator.storage.paths import require_private

        path = self.db.paths.resolve(row["answer_path"])
        require_private(path, directory=False)
        if path.stat().st_size > 8192:
            raise ValueError("clarification context exceeds limit")
        context = json.loads(path.read_text())["context"]
        if not isinstance(context, str) or len(context.encode()) > 4096:
            raise ValueError("invalid clarification context")
        return "\nCoordinator task context (no additional permissions):\n" + context
