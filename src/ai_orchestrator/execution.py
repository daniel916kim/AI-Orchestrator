"""Backend-neutral execution contracts, with no process or persistence implementation."""

from collections.abc import AsyncIterator
from dataclasses import dataclass, field
from typing import Protocol
from uuid import UUID

from .domain import validation as v
from .domain.events import Event
from .domain.models import (
    Attempt,
    AttemptRef,
    AttemptResult,
    Capability,
    ClientProfile,
    InputRequest,
    InputStatus,
    Session,
    Task,
    Workspace,
)
from .domain.states import AttemptState, ProcessState, SubmissionState, TaskState


@dataclass(frozen=True, slots=True)
class ExecutionRequest:
    task: Task
    attempt: Attempt
    workspace: Workspace
    session: Session
    profile: ClientProfile
    client_version: str
    required_capabilities: tuple[Capability, ...] = (Capability.COMPLETION,)
    continuation_id: str | None = None
    dispatch_id: UUID | None = None

    def __post_init__(self) -> None:
        for value, kind in (
            (self.task, Task),
            (self.attempt, Attempt),
            (self.workspace, Workspace),
            (self.session, Session),
            (self.profile, ClientProfile),
        ):
            if not isinstance(value, kind):
                raise ValueError(f"expected {kind.__name__} in execution request")
        owner = self.attempt.owner
        if (
            owner.run_id != self.task.run_id
            or owner.task_id != self.task.id
            or self.workspace.owner != owner
            or self.session.owner != owner
            or self.attempt.workspace_id != self.workspace.id
            or self.attempt.profile_id != self.profile.id
            or self.attempt.criteria != self.task.criteria
        ):
            raise ValueError("execution records have mismatched ownership or criteria")
        if (
            self.task.state is not (TaskState.RUNNING if self.dispatch_id else TaskState.READY)
            or self.attempt.state is not AttemptState.PENDING
            or self.attempt.submission is not SubmissionState.NOT_SUBMITTED
            or self.session.state is not ProcessState.CREATED
        ):
            raise ValueError("start requires a ready task and fresh attempt/session")
        if self.dispatch_id is not None:
            v.identifier(self.dispatch_id, "dispatch id")
        self.profile.require_version(self.client_version)
        v.unique_tuple(self.required_capabilities, Capability, "required_capabilities")
        self.profile.capabilities.require(*self.required_capabilities)
        if self.continuation_id is not None:
            v.text(self.continuation_id, "continuation id")
            self.profile.capabilities.require(Capability.RESUME)


@dataclass(frozen=True, slots=True)
class UserInput:
    """Ephemeral input; never serialize, persist, or include content in events/logs."""

    request_id: UUID
    owner: AttemptRef
    input_owner_id: UUID
    content: str = field(repr=False)

    def __post_init__(self) -> None:
        v.identifier(self.request_id, "request id")
        if not isinstance(self.owner, AttemptRef):
            raise ValueError("input owner must be AttemptRef")
        v.identifier(self.input_owner_id, "input owner id")
        v.text(self.content, "input content", empty=True)

    def validate_for(self, request: InputRequest, profile: ClientProfile) -> None:
        profile.capabilities.require(Capability.LIVE_INPUT)
        if (
            request.id != self.request_id
            or request.owner != self.owner
            or request.input_owner_id != self.input_owner_id
            or request.status is not InputStatus.PENDING
        ):
            raise ValueError("stale, duplicate, or unowned input response")


class ExecutionHandle(Protocol):
    """One attempt. Implementations persist observations before streaming events.

    Event IDs are durable and strictly increase after the caller's cursor; gaps
    are allowed. Input ownership/resolution updates must be transactional and
    validated against the live request. Cancellation acknowledges the request,
    not completed cleanup. collect_result returns evidence, not task acceptance.
    """

    @property
    def owner(self) -> AttemptRef: ...

    @property
    def session_id(self) -> UUID: ...

    def events(self, *, after_event_id: int = 0) -> AsyncIterator[Event]: ...

    async def submit_input(self, response: UserInput) -> None: ...

    async def cancel(self, reason: str) -> None: ...

    async def collect_result(self) -> AttemptResult: ...


class ExecutionBackend(Protocol):
    async def start(self, request: ExecutionRequest) -> ExecutionHandle:
        """Start exactly this fresh attempt; never silently retry or replace it."""
        ...
