"""Independent task, attempt, and process states; no scheduling policy."""

from enum import StrEnum


class RunState(StrEnum):
    PENDING = "pending"
    RUNNING = "running"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"


class TaskState(StrEnum):
    PENDING = "pending"
    READY = "ready"
    RUNNING = "running"
    WAITING_FOR_INPUT = "waiting_for_input"
    WAITING_FOR_INSPECTION = "waiting_for_inspection"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    BLOCKED = "blocked"
    INTERRUPTED = "interrupted"


class AttemptState(StrEnum):
    PENDING = "pending"
    STARTING = "starting"
    RUNNING = "running"
    WAITING_FOR_INPUT = "waiting_for_input"
    WAITING_FOR_INSPECTION = "waiting_for_inspection"
    SUCCEEDED = "succeeded"
    FAILED = "failed"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"


class ProcessState(StrEnum):
    CREATED = "created"
    STARTING = "starting"
    RUNNING = "running"
    EXITED = "exited"
    LOST = "lost"


class SubmissionState(StrEnum):
    NOT_SUBMITTED = "not_submitted"
    SUBMITTED = "submitted"
    UNKNOWN = "unknown"


class CompletionState(StrEnum):
    NOT_OBSERVED = "not_observed"
    CONFIRMED = "confirmed"
    AMBIGUOUS = "ambiguous"


class InvalidTransition(ValueError):
    """A lifecycle transition would violate the current state."""


def require_run_transition(current: RunState, target: RunState) -> None:
    allowed = {
        RunState.PENDING: {RunState.RUNNING, RunState.CANCELLED},
        RunState.RUNNING: {
            RunState.SUCCEEDED,
            RunState.FAILED,
            RunState.CANCELLED,
            RunState.INTERRUPTED,
        },
    }
    if (
        not isinstance(current, RunState)
        or not isinstance(target, RunState)
        or target not in allowed.get(current, set())
    ):
        raise InvalidTransition("invalid run state transition")


_TASK_TRANSITIONS = {
    TaskState.PENDING: {TaskState.READY, TaskState.BLOCKED, TaskState.CANCELLED},
    TaskState.READY: {TaskState.RUNNING, TaskState.BLOCKED, TaskState.CANCELLED},
    TaskState.RUNNING: {
        TaskState.WAITING_FOR_INPUT,
        TaskState.WAITING_FOR_INSPECTION,
        TaskState.SUCCEEDED,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.INTERRUPTED,
    },
    TaskState.WAITING_FOR_INSPECTION: {
        TaskState.RUNNING,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.INTERRUPTED,
    },
    TaskState.WAITING_FOR_INPUT: {
        TaskState.WAITING_FOR_INSPECTION,
        TaskState.RUNNING,
        TaskState.FAILED,
        TaskState.CANCELLED,
        TaskState.INTERRUPTED,
    },
    TaskState.BLOCKED: {TaskState.READY, TaskState.CANCELLED},
}
_ATTEMPT_TRANSITIONS = {
    AttemptState.PENDING: {AttemptState.STARTING, AttemptState.CANCELLED},
    AttemptState.STARTING: {
        AttemptState.RUNNING,
        AttemptState.WAITING_FOR_INPUT,
        AttemptState.WAITING_FOR_INSPECTION,
        AttemptState.FAILED,
        AttemptState.CANCELLED,
        AttemptState.INTERRUPTED,
    },
    AttemptState.RUNNING: {
        AttemptState.WAITING_FOR_INPUT,
        AttemptState.WAITING_FOR_INSPECTION,
        AttemptState.SUCCEEDED,
        AttemptState.FAILED,
        AttemptState.CANCELLED,
        AttemptState.INTERRUPTED,
    },
    AttemptState.WAITING_FOR_INSPECTION: {
        AttemptState.RUNNING,
        AttemptState.FAILED,
        AttemptState.CANCELLED,
        AttemptState.INTERRUPTED,
    },
    AttemptState.WAITING_FOR_INPUT: {
        AttemptState.WAITING_FOR_INSPECTION,
        AttemptState.STARTING,
        AttemptState.RUNNING,
        AttemptState.FAILED,
        AttemptState.CANCELLED,
        AttemptState.INTERRUPTED,
    },
}
_PROCESS_TRANSITIONS = {
    ProcessState.CREATED: {ProcessState.STARTING},
    ProcessState.STARTING: {ProcessState.RUNNING, ProcessState.EXITED, ProcessState.LOST},
    ProcessState.RUNNING: {ProcessState.EXITED, ProcessState.LOST},
}


def require_task_transition(current: TaskState, target: TaskState) -> None:
    if not isinstance(current, TaskState) or not isinstance(target, TaskState):
        raise InvalidTransition("task states must be TaskState values")
    if target not in _TASK_TRANSITIONS.get(current, set()):
        raise InvalidTransition(f"task cannot transition from {current} to {target}")


def require_attempt_transition(current: AttemptState, target: AttemptState) -> None:
    if not isinstance(current, AttemptState) or not isinstance(target, AttemptState):
        raise InvalidTransition("attempt states must be AttemptState values")
    if target not in _ATTEMPT_TRANSITIONS.get(current, set()):
        raise InvalidTransition(f"attempt cannot transition from {current} to {target}")


def require_process_transition(current: ProcessState, target: ProcessState) -> None:
    if not isinstance(current, ProcessState) or not isinstance(target, ProcessState):
        raise InvalidTransition("process states must be ProcessState values")
    if target not in _PROCESS_TRANSITIONS.get(current, set()):
        raise InvalidTransition(f"process cannot transition from {current} to {target}")
