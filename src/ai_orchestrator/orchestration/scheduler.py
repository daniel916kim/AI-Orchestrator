"""Pure graph policy. Inputs are committed snapshots, never client-turn notifications."""

from dataclasses import dataclass
from enum import StrEnum
from uuid import UUID

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import Attempt, Task
from ai_orchestrator.domain.states import AttemptState, RunState, TaskState

TERMINAL_TASKS = frozenset(
    {
        TaskState.SUCCEEDED,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.INTERRUPTED,
        TaskState.BLOCKED,
    }
)
BAD_DEPENDENCIES = TERMINAL_TASKS - {TaskState.SUCCEEDED}


@dataclass(frozen=True, slots=True)
class TaskSnapshot:
    task: Task
    accepted_attempt: Attempt | None = None
    cleanup_confirmed: bool = False
    handoffs_ready: bool = True
    clarification_resolved: bool = True
    dispatched: bool = False

    @property
    def accepted(self) -> bool:
        attempt = self.accepted_attempt
        if self.task.state is not TaskState.SUCCEEDED or attempt is None:
            return False
        return (
            attempt.owner.run_id == self.task.run_id
            and attempt.owner.task_id == self.task.id
            and attempt.criteria == self.task.criteria
            and attempt.state is AttemptState.SUCCEEDED
            and attempt.result is not None
            and self.cleanup_confirmed
        )


@dataclass(frozen=True, slots=True)
class Capacity:
    sessions: int = 2
    occupied_sessions: int = 0
    preparation_workers: int = 2
    occupied_preparations: int = 0
    validation_workers: int = 1
    occupied_validations: int = 0
    git_workers: int = 1
    occupied_git: int = 0
    cleanup_hold: bool = False

    def __post_init__(self) -> None:
        for limit, occupied in (
            ("sessions", "occupied_sessions"),
            ("preparation_workers", "occupied_preparations"),
            ("validation_workers", "occupied_validations"),
            ("git_workers", "occupied_git"),
        ):
            v.integer(getattr(self, limit), limit, minimum=1)
            v.integer(getattr(self, occupied), occupied, minimum=0)
        v.boolean(self.cleanup_hold, "cleanup hold")

    @property
    def dispatch_slots(self) -> int:
        if self.cleanup_hold:
            return 0
        return max(
            0,
            min(
                self.sessions - self.occupied_sessions,
                self.preparation_workers - self.occupied_preparations,
            ),
        )


@dataclass(frozen=True, slots=True)
class TaskReason:
    task_id: UUID
    reason: str


@dataclass(frozen=True, slots=True)
class Schedule:
    ready: tuple[UUID, ...]
    dispatch: tuple[UUID, ...]
    blocked: tuple[TaskReason, ...]
    waiting: tuple[TaskReason, ...]


def _validate(tasks: tuple[TaskSnapshot, ...]) -> None:
    if not tasks or len({t.task.id for t in tasks}) != len(tasks):
        raise ValueError("scheduling requires a nonempty unique graph")
    if len({t.task.run_id for t in tasks}) != 1:
        raise ValueError("graph crosses run boundaries")
    seen: set[UUID] = set()
    for item in tasks:
        if not set(item.task.dependencies) <= seen:
            raise ValueError("snapshots must be in stable topological order")
        seen.add(item.task.id)


def schedule(
    tasks: tuple[TaskSnapshot, ...], capacity: Capacity, *, cancelled: bool = False
) -> Schedule:
    """Select in supplied stable topological order; propagate failures in one pass."""
    _validate(tasks)
    by_id = {item.task.id: item for item in tasks}
    blocked_ids: set[UUID] = set()
    blocked: list[TaskReason] = []
    waiting: list[TaskReason] = []
    ready: list[UUID] = []
    for item in tasks:
        task = item.task
        if task.state not in (TaskState.PENDING, TaskState.READY):
            continue
        if cancelled:
            waiting.append(TaskReason(task.id, "run_cancelled"))
            continue
        failed = tuple(
            dep
            for dep in task.dependencies
            if by_id[dep].task.state in BAD_DEPENDENCIES or dep in blocked_ids
        )
        if failed:
            blocked_ids.add(task.id)
            blocked.append(
                TaskReason(task.id, "dependency_unavailable:" + ",".join(map(str, failed)))
            )
        elif any(not by_id[dep].accepted for dep in task.dependencies):
            waiting.append(TaskReason(task.id, "dependency_not_accepted"))
        elif not item.handoffs_ready:
            waiting.append(TaskReason(task.id, "handoffs_unavailable"))
        elif not item.clarification_resolved:
            waiting.append(TaskReason(task.id, "clarification_pending"))
        elif item.dispatched:
            waiting.append(TaskReason(task.id, "dispatch_already_reserved"))
        else:
            ready.append(task.id)
    return Schedule(
        tuple(ready), tuple(ready[: capacity.dispatch_slots]), tuple(blocked), tuple(waiting)
    )


class StageOutcome(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"


@dataclass(frozen=True, slots=True)
class Aggregate:
    state: RunState
    phase: str
    reasons: tuple[str, ...] = ()


def aggregate(
    tasks: tuple[TaskSnapshot, ...],
    capacity: Capacity,
    *,
    cancelled: bool = False,
    ownership_lost: bool = False,
    integration: StageOutcome = StageOutcome.PENDING,
    combined_checks: StageOutcome = StageOutcome.PENDING,
) -> Aggregate:
    """Task, integration and check outcomes remain separate. Empty queues prove nothing."""
    plan = schedule(tasks, capacity, cancelled=cancelled)
    reasons: list[str] = []
    if cancelled:
        reasons.append("run_cancelled")
    if ownership_lost:
        reasons.append("ownership_interrupted")
    if capacity.cleanup_hold:
        reasons.append("cleanup_uncertain")
    if capacity.cleanup_hold or ownership_lost:
        if capacity.cleanup_hold or capacity.occupied_sessions or capacity.occupied_git:
            return Aggregate(RunState.RUNNING, "ownership_unresolved", tuple(reasons))
    unsettled = any(t.task.state not in TERMINAL_TASKS for t in tasks)
    workers = (
        capacity.occupied_validations or capacity.occupied_preparations or capacity.occupied_git
    )
    if capacity.occupied_sessions or workers or unsettled:
        phase = "executing"
        if cancelled:
            phase = "cancelling"
        elif ownership_lost:
            phase = "ownership_unresolved"
        elif capacity.occupied_validations:
            phase = "validating"
        elif any(t.task.state is TaskState.WAITING_FOR_INSPECTION for t in tasks):
            phase = "pending_inspection"
        elif any(t.task.state is TaskState.WAITING_FOR_INPUT for t in tasks) or any(
            r.reason == "clarification_pending" for r in plan.waiting
        ):
            phase = "pending_input"
        elif plan.blocked:
            phase = "dependency_blocked"
        elif not plan.ready and not capacity.occupied_sessions:
            phase = "pending_evidence"
        return Aggregate(RunState.RUNNING, phase, tuple(reasons))
    if cancelled:
        return Aggregate(RunState.CANCELLED, "cancelled", tuple(reasons))
    if ownership_lost or any(t.task.state is TaskState.INTERRUPTED for t in tasks):
        return Aggregate(RunState.INTERRUPTED, "interrupted", tuple(reasons))
    if any(t.task.state is TaskState.CANCELLED for t in tasks):
        return Aggregate(RunState.CANCELLED, "cancelled", ("task_cancelled",))
    if any(t.task.state in BAD_DEPENDENCIES for t in tasks):
        return Aggregate(RunState.FAILED, "dependency_failed", ("required_task_unaccepted",))
    if not all(t.accepted for t in tasks):
        return Aggregate(RunState.RUNNING, "pending_evidence", ("acceptance_or_cleanup_missing",))
    for stage, outcome in (("integration", integration), ("combined_checks", combined_checks)):
        if outcome is StageOutcome.INTERRUPTED:
            return Aggregate(RunState.INTERRUPTED, stage, (stage + "_interrupted",))
        if outcome is StageOutcome.CANCELLED:
            return Aggregate(RunState.CANCELLED, stage, (stage + "_cancelled",))
        if outcome is StageOutcome.FAILED:
            return Aggregate(RunState.FAILED, stage, (stage + "_failed",))
        if outcome is not StageOutcome.SUCCEEDED:
            return Aggregate(RunState.RUNNING, stage)
    return Aggregate(RunState.SUCCEEDED, "complete")
