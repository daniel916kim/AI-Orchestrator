"""Adapt the deterministic terminal fixture to argument submission and typed input ACKs."""

from dataclasses import replace
from datetime import datetime
from uuid import UUID

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.domain.events import (
    ArtifactRecorded,
    Diagnostic,
    InputAcknowledged,
    InputRequested,
    Observation,
    Payload,
)
from ai_orchestrator.execution import ExecutionRequest, UserInput

from .fake_adapter import FakeAdapter


class BackendFakeAdapter(FakeAdapter):
    def __init__(self, scenario: str) -> None:
        super().__init__(scenario)
        self.pending_ack: UUID | None = None

    def prepare(self, request: ExecutionRequest) -> Invocation:
        invocation = super().prepare(request)
        return replace(
            invocation,
            arguments=(
                *invocation.arguments,
                "--initial-task",
                request.task.brief,
                "--automatic-output",
            ),
        )

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]:
        observations = super().feed(data, observed_at=observed_at, eof=eof)
        converted: list[Observation] = []
        for observation in observations:
            payload = observation.payload
            if isinstance(payload, InputRequested):
                self.pending_ack = payload.request_id
            elif isinstance(payload, ArtifactRecorded):
                observation = replace(
                    observation,
                    payload=Diagnostic("fixture_artifact", "Unverified artifact written."),
                )
            elif isinstance(payload, Diagnostic) and payload.code == "fixture_resumed":
                assert self.pending_ack is not None
                observation = replace(observation, payload=InputAcknowledged(self.pending_ack))
                self.pending_ack = None
            converted.append(observation)
        self.take_controls()  # Output ACKs are unnecessary in automatic-output mode.
        return tuple(converted)


class StagedManualFixture(BackendFakeAdapter):
    """Synthetic terminal views exercise the production staged completion policy."""

    def __init__(self) -> None:
        super().__init__("hang")

    def prepare(self, request: ExecutionRequest) -> Invocation:
        from ai_orchestrator.adapters.base import ManualInputMode

        invocation = super().prepare(request)
        program = """
import json
def emit(event):
    print(json.dumps({'event':event,'id':'1'}),flush=True)
emit('ready'); emit('submitted'); emit('hanging')
input(); emit('answer')
input()
"""
        return replace(
            invocation, arguments=("-u", "-c", program), manual_input=ManualInputMode(True, True)
        )

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]:
        from ai_orchestrator.domain.events import ManualControlObserved

        observations = super().feed(data, observed_at=observed_at, eof=eof)
        return tuple(
            replace(o, payload=ManualControlObserved("write", "a" * 64, ("approve-once",)))
            if isinstance(o.payload, Diagnostic) and o.payload.code == "fixture_hanging"
            else replace(o, payload=ManualControlObserved("idle", "b" * 64, ("exit",)))
            if isinstance(o.payload, Diagnostic) and o.payload.code == "fixture_answer"
            else o
            for o in observations
        )

    def encode_input(self, response: UserInput) -> bytes:
        if response.content not in {"approve-once", "exit"}:
            raise ValueError("unselected fixture action")
        return b"go\n"


class ManualFixtureAdapter(BackendFakeAdapter):
    """Verified fixture framing only; this never changes real-client capability gates."""

    def __init__(
        self,
        *,
        prompt: str = "ambiguous",
        after: str = "hang",
        exit_after: float = 0,
        confirmation: bool = False,
    ) -> None:
        super().__init__("hang")
        self.prompt = prompt
        self.after = after
        self.exit_after = exit_after
        self.confirmation = confirmation

    def prepare(self, request: ExecutionRequest) -> Invocation:
        from ai_orchestrator.adapters.base import ManualInputMode

        request = replace(request, task=replace(request.task, brief="fixture manual task"))
        invocation = super().prepare(request)
        prompt = {
            "ambiguous": "hanging",
            "unknown": "unrecognized_prompt",
            "genuine": "input_request",
        }[self.prompt]
        program = f"""
import json, sys, termios, time, signal
settings = termios.tcgetattr(0)
settings[3] &= ~termios.ECHO
termios.tcsetattr(0, termios.TCSANOW, settings)
def emit(event):
    print(json.dumps({{"event": event, "id": "1"}}), flush=True)
def late(*args):
    emit("completed")
    raise SystemExit(0)
signal.signal(signal.SIGTERM, late)
emit("ready")
emit("submitted")
emit({prompt!r})
if {self.exit_after!r}:
    time.sleep({self.exit_after!r})
else:
    input()
    emit("answer")
    if {self.after!r} == "complete":
        emit("completed")
    elif {self.after!r} == "exit":
        time.sleep(0.3)
    else:
        time.sleep(30)
"""
        return replace(
            invocation,
            arguments=("-u", "-c", program),
            manual_input=ManualInputMode(self.confirmation),
        )

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]:
        from ai_orchestrator.domain.events import CompletionObserved
        from ai_orchestrator.domain.states import CompletionState

        observations = super().feed(data, observed_at=observed_at, eof=eof)
        return tuple(
            replace(o, payload=CompletionObserved(CompletionState.AMBIGUOUS))
            if isinstance(o.payload, Diagnostic) and o.payload.code == "fixture_hanging"
            else o
            for o in observations
        )

    def _interpret(self, message: dict[str, object]) -> Payload:
        if message.get("event") == "completed":
            self.input_id = None
        return super()._interpret(message)

    def encode_input(self, response: UserInput) -> bytes:
        if any(not char.isprintable() for char in response.content):
            raise ValueError("fixture accepts printable lines only")
        return (response.content + "\n").encode()
