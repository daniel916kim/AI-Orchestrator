"""Typed observations and versioned durable events with strict JSON boundaries."""

import re
from collections.abc import Iterable
from dataclasses import dataclass, fields, is_dataclass
from datetime import datetime
from enum import StrEnum
from uuid import UUID

from . import validation as v
from .models import (
    AttemptRef,
    CheckResult,
    CheckStatus,
    Failure,
    InputKind,
    InputStatus,
    Usage,
    validate_exit,
)
from .states import (
    AttemptState,
    CompletionState,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
    require_attempt_transition,
    require_process_transition,
    require_run_transition,
    require_task_transition,
)


@dataclass(frozen=True, slots=True)
class EventScope:
    run_id: UUID
    task_id: UUID | None = None
    attempt_id: UUID | None = None
    session_id: UUID | None = None

    def __post_init__(self) -> None:
        v.identifier(self.run_id, "run id")
        for name in ("task_id", "attempt_id", "session_id"):
            value = getattr(self, name)
            if value is not None:
                v.identifier(value, name)
        if self.attempt_id is not None and self.task_id is None:
            raise ValueError("an attempt event requires a task")
        if self.session_id is not None and self.attempt_id is None:
            raise ValueError("a session event requires an attempt")

    @classmethod
    def for_attempt(cls, owner: AttemptRef, session_id: UUID | None = None) -> "EventScope":
        return cls(owner.run_id, owner.task_id, owner.attempt_id, session_id)


@dataclass(frozen=True, slots=True)
class RunStateChanged:
    previous: RunState
    current: RunState

    def __post_init__(self) -> None:
        require_run_transition(self.previous, self.current)


@dataclass(frozen=True, slots=True)
class TaskStateChanged:
    previous: TaskState
    current: TaskState

    def __post_init__(self) -> None:
        require_task_transition(self.previous, self.current)


@dataclass(frozen=True, slots=True)
class AttemptStateChanged:
    previous: AttemptState
    current: AttemptState

    def __post_init__(self) -> None:
        require_attempt_transition(self.previous, self.current)


@dataclass(frozen=True, slots=True)
class ProcessStateChanged:
    previous: ProcessState
    current: ProcessState
    exit_code: int | None = None

    def __post_init__(self) -> None:
        require_process_transition(self.previous, self.current)
        validate_exit(self.current, self.exit_code)


@dataclass(frozen=True, slots=True)
class SubmissionObserved:
    state: SubmissionState

    def __post_init__(self) -> None:
        v.enum(self.state, SubmissionState, "submission")


@dataclass(frozen=True, slots=True)
class CompletionObserved:
    state: CompletionState

    def __post_init__(self) -> None:
        v.enum(self.state, CompletionState, "completion")


@dataclass(frozen=True, slots=True)
class InputRequested:
    request_id: UUID
    kind: InputKind
    confirmed: bool

    def __post_init__(self) -> None:
        v.identifier(self.request_id, "request id")
        v.enum(self.kind, InputKind, "input kind")
        v.boolean(self.confirmed, "confirmed")
        if self.kind is InputKind.UNKNOWN and self.confirmed:
            raise ValueError("unknown prompts cannot establish a confirmed input wait")


@dataclass(frozen=True, slots=True)
class InputResolved:
    request_id: UUID
    owner_id: UUID
    status: InputStatus

    def __post_init__(self) -> None:
        v.identifier(self.request_id, "request id")
        v.identifier(self.owner_id, "input owner id")
        v.enum(self.status, InputStatus, "input status")
        if self.status is InputStatus.PENDING:
            raise ValueError("input resolution must be terminal")


@dataclass(frozen=True, slots=True)
class ArtifactRecorded:
    artifact_id: UUID

    def __post_init__(self) -> None:
        v.identifier(self.artifact_id, "artifact id")


@dataclass(frozen=True, slots=True)
class OutputRecorded:
    path: str
    offset: int
    length: int
    truncated: bool = False

    def __post_init__(self) -> None:
        v.relative_path(self.path, "transcript path")
        v.integer(self.offset, "transcript offset", minimum=0)
        v.integer(self.length, "transcript length", minimum=0)
        v.boolean(self.truncated, "truncated")


@dataclass(frozen=True, slots=True)
class Diagnostic:
    code: str
    message: str

    def __post_init__(self) -> None:
        v.text(self.code, "diagnostic code")
        v.text(self.message, "diagnostic message")


@dataclass(frozen=True, slots=True)
class ManualControlObserved:
    """A terminal view needing operator inspection, never an approval or completion."""

    stage: str
    fingerprint: str
    actions: tuple[str, ...]

    def __post_init__(self) -> None:
        if self.stage not in {
            "theme",
            "notes",
            "trust",
            "write",
            "idle",
            "exit-confirm",
            "unknown",
        }:
            raise ValueError("unknown manual stage")
        if not re.fullmatch(r"[0-9a-f]{64}", self.fingerprint):
            raise ValueError("invalid terminal fingerprint")
        v.unique_tuple(self.actions, str, "manual actions")
        if len(self.actions) > 4 or any(
            a
            not in {
                "theme-default",
                "continue-notes",
                "trust-workspace",
                "deny",
                "approve-once",
                "exit",
            }
            for a in self.actions
        ):
            raise ValueError("unknown manual action")


@dataclass(frozen=True, slots=True)
class UsageReported:
    usage: Usage

    def __post_init__(self) -> None:
        if not isinstance(self.usage, Usage):
            raise ValueError("usage must be Usage")


@dataclass(frozen=True, slots=True)
class ClientSessionObserved:
    client_session_id: str

    def __post_init__(self) -> None:
        v.text(self.client_session_id, "client session id")


@dataclass(frozen=True, slots=True)
class CommandOutcomeObserved:
    """Client tool evidence, independent of orchestrator-owned project checks."""

    item_id: str
    status: str
    exit_code: int | None = None

    def __post_init__(self) -> None:
        v.text(self.item_id, "command item id")
        if self.status not in ("completed", "failed"):
            raise ValueError("command outcome must be terminal")
        if self.exit_code is not None:
            v.integer(self.exit_code, "command exit code")
        if self.status == "completed" and self.exit_code != 0:
            raise ValueError("completed commands require exit code zero")


@dataclass(frozen=True, slots=True)
class ClientFailureObserved:
    failure: Failure

    def __post_init__(self) -> None:
        if not isinstance(self.failure, Failure):
            raise ValueError("client failure must be Failure")


@dataclass(frozen=True, slots=True)
class InputAcknowledged:
    """Client confirms a sent response; the engine still owns input resolution."""

    request_id: UUID

    def __post_init__(self) -> None:
        v.identifier(self.request_id, "acknowledged request id")


@dataclass(frozen=True, slots=True)
class ExecutionTimingObserved:
    active_seconds: float
    waiting_request_id: UUID | None = None
    stopped: bool = False

    def __post_init__(self) -> None:
        v.number(self.active_seconds, "active seconds")
        v.boolean(self.stopped, "stopped")
        if self.waiting_request_id is not None:
            v.identifier(self.waiting_request_id, "waiting request id")
        if self.stopped and self.waiting_request_id is not None:
            raise ValueError("stopped timing cannot wait for input")


@dataclass(frozen=True, slots=True)
class CleanupObserved:
    group_absent: bool
    descriptors_closed: bool
    tool_cleanup_verified: bool

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            v.boolean(getattr(self, name), name)

    @property
    def confirmed(self) -> bool:
        return self.group_absent and self.descriptors_closed and self.tool_cleanup_verified


@dataclass(frozen=True, slots=True)
class ValidationStarted:
    validation_id: UUID
    report_path: str

    def __post_init__(self) -> None:
        v.identifier(self.validation_id, "validation id")
        v.relative_path(self.report_path, "validation report path")


@dataclass(frozen=True, slots=True)
class ValidationFinished(ValidationStarted):
    accepted: bool

    def __post_init__(self) -> None:
        ValidationStarted.__post_init__(self)
        v.boolean(self.accepted, "accepted")


@dataclass(frozen=True, slots=True)
class CheckObserved:
    result: CheckResult
    output_path: str | None
    cleanup_confirmed: bool

    def __post_init__(self) -> None:
        if not isinstance(self.result, CheckResult):
            raise ValueError("check observation requires a CheckResult")
        if self.output_path is not None:
            v.relative_path(self.output_path, "check output path")
        v.boolean(self.cleanup_confirmed, "check cleanup")


type Payload = (
    RunStateChanged
    | TaskStateChanged
    | AttemptStateChanged
    | ProcessStateChanged
    | SubmissionObserved
    | CompletionObserved
    | InputRequested
    | InputResolved
    | ArtifactRecorded
    | OutputRecorded
    | Diagnostic
    | ManualControlObserved
    | UsageReported
    | ClientSessionObserved
    | CommandOutcomeObserved
    | ClientFailureObserved
    | InputAcknowledged
    | ExecutionTimingObserved
    | CleanupObserved
    | ValidationStarted
    | ValidationFinished
    | CheckObserved
)


class EventKind(StrEnum):
    RUN_STATE_CHANGED = "run_state_changed"
    TASK_STATE_CHANGED = "task_state_changed"
    ATTEMPT_STATE_CHANGED = "attempt_state_changed"
    PROCESS_STATE_CHANGED = "process_state_changed"
    SUBMISSION_OBSERVED = "submission_observed"
    COMPLETION_OBSERVED = "completion_observed"
    INPUT_REQUESTED = "input_requested"
    INPUT_RESOLVED = "input_resolved"
    ARTIFACT_RECORDED = "artifact_recorded"
    OUTPUT_RECORDED = "output_recorded"
    DIAGNOSTIC = "diagnostic"
    MANUAL_CONTROL_OBSERVED = "manual_control_observed"
    USAGE_REPORTED = "usage_reported"
    CLIENT_SESSION_OBSERVED = "client_session_observed"
    COMMAND_OUTCOME_OBSERVED = "command_outcome_observed"
    CLIENT_FAILURE_OBSERVED = "client_failure_observed"
    INPUT_ACKNOWLEDGED = "input_acknowledged"
    EXECUTION_TIMING_OBSERVED = "execution_timing_observed"
    CLEANUP_OBSERVED = "cleanup_observed"
    VALIDATION_STARTED = "validation_started"
    VALIDATION_FINISHED = "validation_finished"
    CHECK_OBSERVED = "check_observed"


class EventSource(StrEnum):
    CLIENT = "client"
    ENGINE = "engine"
    OPERATOR = "operator"


_KINDS: dict[type[object], EventKind] = {
    RunStateChanged: EventKind.RUN_STATE_CHANGED,
    TaskStateChanged: EventKind.TASK_STATE_CHANGED,
    AttemptStateChanged: EventKind.ATTEMPT_STATE_CHANGED,
    ProcessStateChanged: EventKind.PROCESS_STATE_CHANGED,
    SubmissionObserved: EventKind.SUBMISSION_OBSERVED,
    CompletionObserved: EventKind.COMPLETION_OBSERVED,
    InputRequested: EventKind.INPUT_REQUESTED,
    InputResolved: EventKind.INPUT_RESOLVED,
    ArtifactRecorded: EventKind.ARTIFACT_RECORDED,
    OutputRecorded: EventKind.OUTPUT_RECORDED,
    Diagnostic: EventKind.DIAGNOSTIC,
    ManualControlObserved: EventKind.MANUAL_CONTROL_OBSERVED,
    UsageReported: EventKind.USAGE_REPORTED,
    ClientSessionObserved: EventKind.CLIENT_SESSION_OBSERVED,
    CommandOutcomeObserved: EventKind.COMMAND_OUTCOME_OBSERVED,
    ClientFailureObserved: EventKind.CLIENT_FAILURE_OBSERVED,
    InputAcknowledged: EventKind.INPUT_ACKNOWLEDGED,
    ExecutionTimingObserved: EventKind.EXECUTION_TIMING_OBSERVED,
    CleanupObserved: EventKind.CLEANUP_OBSERVED,
    ValidationStarted: EventKind.VALIDATION_STARTED,
    ValidationFinished: EventKind.VALIDATION_FINISHED,
    CheckObserved: EventKind.CHECK_OBSERVED,
}


@dataclass(frozen=True, slots=True)
class Observation:
    """An adapter/engine observation before storage assigns a durable event ID."""

    scope: EventScope
    payload: Payload
    observed_at: datetime
    source: EventSource

    def __post_init__(self) -> None:
        if not isinstance(self.scope, EventScope) or type(self.payload) not in _KINDS:
            raise ValueError("unknown event scope or payload")
        v.utc(self.observed_at, "observed_at")
        v.enum(self.source, EventSource, "event source")
        if isinstance(
            self.payload,
            (
                RunStateChanged,
                TaskStateChanged,
                AttemptStateChanged,
                ProcessStateChanged,
                ExecutionTimingObserved,
                CleanupObserved,
                ValidationStarted,
                CheckObserved,
            ),
        ):
            if self.source is not EventSource.ENGINE:
                raise ValueError("only the engine can author lifecycle state changes")
        if isinstance(self.payload, InputResolved) and self.source is EventSource.CLIENT:
            raise ValueError("a client cannot resolve its own input requests")
        if isinstance(self.payload, TaskStateChanged):
            if self.scope.task_id is None:
                raise ValueError("task state events require task provenance")
        elif (
            not isinstance(self.payload, (Diagnostic, RunStateChanged))
            and self.scope.attempt_id is None
        ):
            raise ValueError("execution events require attempt provenance")
        if (
            isinstance(
                self.payload,
                (
                    ProcessStateChanged,
                    OutputRecorded,
                    ClientSessionObserved,
                    CleanupObserved,
                    ManualControlObserved,
                ),
            )
            and self.scope.session_id is None
        ):
            raise ValueError("process/output events require session provenance")

    def record(self, event_id: int) -> "Event":
        """Storage supplies an ID; this method does not claim to persist anything."""
        return Event(self.scope, self.payload, self.observed_at, self.source, event_id)


@dataclass(frozen=True, slots=True)
class Event(Observation):
    id: int

    def __post_init__(self) -> None:
        # Explicit base call avoids zero-argument super() with slots dataclasses.
        Observation.__post_init__(self)
        v.integer(self.id, "event id", minimum=1)

    @property
    def kind(self) -> EventKind:
        return _KINDS[type(self.payload)]

    def to_dict(self) -> dict[str, object]:
        return {
            "version": 1,
            "id": self.id,
            "scope": _encode(self.scope),
            "observed_at": self.observed_at.isoformat(),
            "source": self.source.value,
            "kind": self.kind.value,
            "payload": _encode(self.payload),
        }

    @classmethod
    def from_dict(cls, value: object) -> "Event":
        data = _record(
            value, {"version", "id", "scope", "observed_at", "source", "kind", "payload"}
        )
        if type(data["version"]) is not int or data["version"] != 1:
            raise ValueError("unsupported event schema version")
        scope = _record(data["scope"], {"run_id", "task_id", "attempt_id", "session_id"})
        return cls(
            EventScope(
                _uuid(scope["run_id"]),
                *(
                    None if scope[name] is None else _uuid(scope[name])
                    for name in ("task_id", "attempt_id", "session_id")
                ),
            ),
            _decode_payload(_enum(EventKind, data["kind"]), data["payload"]),
            datetime.fromisoformat(_text(data["observed_at"])),
            _enum(EventSource, data["source"]),
            _integer(data["id"]),
        )


def validate_event_order(events: Iterable[Event], *, after_id: int = 0) -> None:
    """Require increasing durable IDs, allowing gaps from other runs/sessions."""
    v.integer(after_id, "event cursor", minimum=0)
    previous = after_id
    for event in events:
        if not isinstance(event, Event) or event.id <= previous:
            raise ValueError("events must have strictly increasing IDs after the cursor")
        previous = event.id


def _encode(value: object) -> object:
    if isinstance(value, tuple):
        return [_encode(item) for item in value]
    if isinstance(value, (UUID, StrEnum)):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        return {field.name: _encode(getattr(value, field.name)) for field in fields(value)}
    return value


def _record(value: object, keys: set[str]) -> dict[str, object]:
    if not isinstance(value, dict) or set(value) != keys:
        raise ValueError(f"record must contain exactly: {', '.join(sorted(keys))}")
    return {key: value[key] for key in keys}


def _text(value: object) -> str:
    v.text(value, "serialized string")
    assert isinstance(value, str)
    return value


def _integer(value: object) -> int:
    v.integer(value, "serialized integer")
    assert isinstance(value, int)
    return value


def _boolean(value: object) -> bool:
    v.boolean(value, "serialized boolean")
    assert isinstance(value, bool)
    return value


def _uuid(value: object) -> UUID:
    return UUID(_text(value))


def _enum[E: StrEnum](kind: type[E], value: object) -> E:
    return kind(_text(value))


def _decode_payload(kind: EventKind, value: object) -> Payload:
    if kind is EventKind.RUN_STATE_CHANGED:
        data = _record(value, {"previous", "current"})
        return RunStateChanged(_enum(RunState, data["previous"]), _enum(RunState, data["current"]))
    if kind in (EventKind.TASK_STATE_CHANGED, EventKind.ATTEMPT_STATE_CHANGED):
        data = _record(value, {"previous", "current"})
        if kind is EventKind.TASK_STATE_CHANGED:
            return TaskStateChanged(
                _enum(TaskState, data["previous"]), _enum(TaskState, data["current"])
            )
        return AttemptStateChanged(
            _enum(AttemptState, data["previous"]), _enum(AttemptState, data["current"])
        )
    if kind is EventKind.PROCESS_STATE_CHANGED:
        data = _record(value, {"previous", "current", "exit_code"})
        return ProcessStateChanged(
            _enum(ProcessState, data["previous"]),
            _enum(ProcessState, data["current"]),
            None if data["exit_code"] is None else _integer(data["exit_code"]),
        )
    if kind in (EventKind.SUBMISSION_OBSERVED, EventKind.COMPLETION_OBSERVED):
        data = _record(value, {"state"})
        return (
            SubmissionObserved(_enum(SubmissionState, data["state"]))
            if kind is EventKind.SUBMISSION_OBSERVED
            else CompletionObserved(_enum(CompletionState, data["state"]))
        )
    if kind is EventKind.INPUT_REQUESTED:
        data = _record(value, {"request_id", "kind", "confirmed"})
        return InputRequested(
            _uuid(data["request_id"]), _enum(InputKind, data["kind"]), _boolean(data["confirmed"])
        )
    if kind is EventKind.INPUT_RESOLVED:
        data = _record(value, {"request_id", "owner_id", "status"})
        return InputResolved(
            _uuid(data["request_id"]), _uuid(data["owner_id"]), _enum(InputStatus, data["status"])
        )
    if kind is EventKind.ARTIFACT_RECORDED:
        return ArtifactRecorded(_uuid(_record(value, {"artifact_id"})["artifact_id"]))
    if kind is EventKind.OUTPUT_RECORDED:
        data = _record(value, {"path", "offset", "length", "truncated"})
        return OutputRecorded(
            _text(data["path"]),
            _integer(data["offset"]),
            _integer(data["length"]),
            _boolean(data["truncated"]),
        )
    if kind is EventKind.DIAGNOSTIC:
        data = _record(value, {"code", "message"})
        return Diagnostic(_text(data["code"]), _text(data["message"]))
    if kind is EventKind.MANUAL_CONTROL_OBSERVED:
        data = _record(value, {"stage", "fingerprint", "actions"})
        if not isinstance(data["actions"], list):
            raise ValueError("manual actions must be an array")
        return ManualControlObserved(
            _text(data["stage"]),
            _text(data["fingerprint"]),
            tuple(_text(a) for a in data["actions"]),
        )
    if kind is EventKind.USAGE_REPORTED:
        data = _record(_record(value, {"usage"})["usage"], set(Usage.__dataclass_fields__))
        return UsageReported(
            Usage(**{key: None if item is None else _integer(item) for key, item in data.items()})
        )
    if kind is EventKind.CLIENT_SESSION_OBSERVED:
        return ClientSessionObserved(
            _text(_record(value, {"client_session_id"})["client_session_id"])
        )
    if kind is EventKind.COMMAND_OUTCOME_OBSERVED:
        data = _record(value, {"item_id", "status", "exit_code"})
        return CommandOutcomeObserved(
            _text(data["item_id"]),
            _text(data["status"]),
            None if data["exit_code"] is None else _integer(data["exit_code"]),
        )
    if kind is EventKind.CLIENT_FAILURE_OBSERVED:
        data = _record(
            _record(value, {"failure"})["failure"], {"code", "message", "effects_uncertain"}
        )
        return ClientFailureObserved(
            Failure(
                _text(data["code"]),
                _text(data["message"]),
                _boolean(data["effects_uncertain"]),
            )
        )
    if kind is EventKind.INPUT_ACKNOWLEDGED:
        return InputAcknowledged(_uuid(_record(value, {"request_id"})["request_id"]))
    if kind is EventKind.EXECUTION_TIMING_OBSERVED:
        data = _record(value, {"active_seconds", "waiting_request_id", "stopped"})
        v.number(data["active_seconds"], "active seconds")
        seconds = data["active_seconds"]
        assert isinstance(seconds, (int, float))
        return ExecutionTimingObserved(
            float(seconds),
            None if data["waiting_request_id"] is None else _uuid(data["waiting_request_id"]),
            _boolean(data["stopped"]),
        )
    if kind is EventKind.CLEANUP_OBSERVED:
        data = _record(value, {"group_absent", "descriptors_closed", "tool_cleanup_verified"})
        return CleanupObserved(
            _boolean(data["group_absent"]),
            _boolean(data["descriptors_closed"]),
            _boolean(data["tool_cleanup_verified"]),
        )
    if kind in (EventKind.VALIDATION_STARTED, EventKind.VALIDATION_FINISHED):
        keys = {"validation_id", "report_path"}
        if kind is EventKind.VALIDATION_FINISHED:
            keys.add("accepted")
        data = _record(value, keys)
        if kind is EventKind.VALIDATION_STARTED:
            return ValidationStarted(_uuid(data["validation_id"]), _text(data["report_path"]))
        return ValidationFinished(
            _uuid(data["validation_id"]), _text(data["report_path"]), _boolean(data["accepted"])
        )
    if kind is EventKind.CHECK_OBSERVED:
        data = _record(value, {"result", "output_path", "cleanup_confirmed"})
        check = _record(data["result"], {"name", "status", "exit_code", "expected_exit_code"})
        result = CheckResult(
            _text(check["name"]),
            _enum(CheckStatus, check["status"]),
            None if check["exit_code"] is None else _integer(check["exit_code"]),
            _integer(check["expected_exit_code"]),
        )
        return CheckObserved(
            result,
            None if data["output_path"] is None else _text(data["output_path"]),
            _boolean(data["cleanup_confirmed"]),
        )
    raise ValueError("unsupported event payload kind")
