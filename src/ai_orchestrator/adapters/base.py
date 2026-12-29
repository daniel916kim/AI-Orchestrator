"""Client-specific protocol interpretation, independent of PTY mechanics."""

from dataclasses import dataclass
from datetime import datetime
from pathlib import Path
from typing import Protocol

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import EventScope, EventSource, Observation
from ai_orchestrator.domain.models import TerminalSize
from ai_orchestrator.execution import ExecutionRequest, UserInput


@dataclass(frozen=True, slots=True)
class ManualInputMode:
    """Trusted adapter evidence for a tested mode, never task/profile configuration.

    encode_input supplies the verified framing; no raw terminal control API exists.
    Completion confirmation records intent but still requires exit and cleanup.
    An opted-in identity observation can confirm interface startup independently
    of task submission; it never authorizes input or establishes completion.
    """

    completion_confirmation: bool = False
    staged_completion: bool = False
    identity_confirms_startup: bool = False

    def __post_init__(self) -> None:
        v.boolean(self.completion_confirmation, "completion_confirmation")
        v.boolean(self.staged_completion, "staged_completion")
        v.boolean(self.identity_confirms_startup, "identity_confirms_startup")
        if self.staged_completion and not self.completion_confirmation:
            raise ValueError("staged completion requires explicit confirmation")


@dataclass(frozen=True, slots=True)
class Invocation:
    executable: Path
    arguments: tuple[str, ...]
    cwd: Path
    size: TerminalSize = TerminalSize()
    requires_process_exit: bool = True
    environment: tuple[tuple[str, str], ...] = ()
    manual_input: ManualInputMode | None = None

    def __post_init__(self) -> None:
        for name in ("executable", "cwd"):
            value = getattr(self, name)
            if not isinstance(value, Path) or not value.is_absolute():
                raise ValueError(f"{name} must be an absolute Path")
            v.text(str(value), name)
        if not isinstance(self.arguments, tuple):
            raise ValueError("arguments must be a tuple")
        for argument in self.arguments:
            v.text(argument, "argument", empty=True)
        if not isinstance(self.size, TerminalSize):
            raise ValueError("size must be TerminalSize")
        v.boolean(self.requires_process_exit, "requires_process_exit")
        validate_environment(self.environment)
        if self.manual_input is not None and not isinstance(self.manual_input, ManualInputMode):
            raise ValueError("manual_input must describe a verified mode")


def validate_environment(environment: tuple[tuple[str, str], ...]) -> None:
    """Validate explicit overrides; unspecified login/runtime variables are inherited."""
    if not isinstance(environment, tuple):
        raise ValueError("environment must be a tuple")
    names: set[str] = set()
    for entry in environment:
        if not isinstance(entry, tuple) or len(entry) != 2:
            raise ValueError("environment entries must be name/value pairs")
        name, value = entry
        v.text(name, "environment name")
        v.text(value, "environment value", empty=True)
        if "=" in name or name in names:
            raise ValueError("environment names must be valid and unique")
        names.add(name)


class ClientAdapter(Protocol):
    """A fresh interpreter per attempt, including explicit continuations.

    prepare builds an argument list without launching a shell. feed accepts
    arbitrary byte boundaries and EOF, returning typed observations without
    allocating durable IDs or touching scheduler state. Returned observations
    must be client-sourced and scoped to the prepared attempt/session. The backend
    must validate that boundary before persisting them. Ambiguous output becomes
    diagnostics/ambiguous completion, never guessed success or approval input.
    Input bytes are prepared only after capability and ownership validation;
    their content must not appear in observations, logs, or persisted records.
    """

    def prepare(self, request: ExecutionRequest) -> Invocation: ...

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]: ...

    def encode_input(self, response: UserInput) -> bytes: ...


def validate_adapter_observations(
    request: ExecutionRequest, observations: tuple[Observation, ...]
) -> None:
    """Reject client attempts to inject durable IDs or another session's events."""
    if not isinstance(observations, tuple):
        raise ValueError("adapter observations must be a tuple")
    scope = EventScope.for_attempt(request.attempt.owner, request.session.id)
    for observation in observations:
        if (
            type(observation) is not Observation
            or observation.scope != scope
            or observation.source is not EventSource.CLIENT
        ):
            raise ValueError("adapter must emit unrecorded client observations for its session")
