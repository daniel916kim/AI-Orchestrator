"""Fixture-only ClientAdapter; makes no claims about any AI client's protocol."""

import json
from datetime import datetime
from pathlib import Path
from uuid import UUID, uuid5

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    ArtifactRecorded,
    CompletionObserved,
    Diagnostic,
    EventScope,
    EventSource,
    InputRequested,
    Observation,
    Payload,
    SubmissionObserved,
)
from ai_orchestrator.domain.models import InputKind
from ai_orchestrator.domain.states import CompletionState, SubmissionState
from ai_orchestrator.execution import ExecutionRequest, UserInput

VERSION = "fake-terminal-client-v1"


class FakeAdapter:
    def __init__(self, scenario: str) -> None:
        self.scenario = scenario
        self.request: ExecutionRequest | None = None
        self.buffer = bytearray()
        self.raw_remaining = 0
        self.controls: list[bytes] = []
        self.received_bytes = 0
        self.child_pids: list[int] = []
        self.ready = False
        self.submitted = False
        self.completed = False
        self.failed_protocol = False
        self.input_id: UUID | None = None
        self.input_kind: InputKind | None = None

    def prepare(self, request: ExecutionRequest) -> Invocation:
        if self.request is not None:
            raise ValueError("use a fresh adapter per attempt")
        request.profile.require_version(VERSION)
        if (
            request.continuation_id is not None
            or "\n" in request.task.brief
            or "\r" in request.task.brief
        ):
            raise ValueError("fixture supports fresh, single-line tasks only")
        self.request = request
        return Invocation(
            request.profile.executable,
            (
                str(Path(__file__).with_name("fake_terminal_client.py")),
                "--scenario",
                self.scenario,
                "--artifact-dir",
                str(request.workspace.path),
            ),
            request.workspace.path,
            request.session.size,
        )

    def _observation(self, payload: Payload, at: datetime) -> Observation:
        assert self.request is not None
        return Observation(
            EventScope.for_attempt(self.request.attempt.owner, self.request.session.id),
            payload,
            at,
            EventSource.CLIENT,
        )

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
    ) -> tuple[Observation, ...]:
        if self.request is None:
            raise ValueError("adapter must be prepared")
        v.utc(observed_at, "observed_at")
        self.received_bytes += len(data)
        self.buffer.extend(data)
        observations: list[Observation] = []
        try:
            while self.buffer and not self.failed_protocol:
                if self.raw_remaining:
                    size = min(self.raw_remaining, len(self.buffer))
                    del self.buffer[:size]
                    self.raw_remaining -= size
                    if self.raw_remaining == 0:
                        self.controls.append(b"ACK\n")
                    continue
                if b"\n" not in self.buffer:
                    if len(self.buffer) > 65536:
                        raise ValueError("oversized fixture record")
                    break
                line, _, tail = self.buffer.partition(b"\n")
                self.buffer = bytearray(tail)
                if len(line) > 65536:
                    raise ValueError("oversized fixture record")
                value: object = json.loads(line)
                if not isinstance(value, dict) or not isinstance(value.get("event"), str):
                    raise ValueError("malformed fixture event")
                payload = self._interpret(value)
                observations.append(self._observation(payload, observed_at))
        except (ValueError, UnicodeDecodeError):
            self.failed_protocol = True
            observations.append(
                self._observation(
                    Diagnostic("fixture_protocol_error", "Unknown or malformed fixture output"),
                    observed_at,
                )
            )
        if self.failed_protocol or (
            eof and (self.buffer or self.raw_remaining or not self.completed)
        ):
            observations.append(
                self._observation(CompletionObserved(CompletionState.AMBIGUOUS), observed_at)
            )
            self.buffer.clear()
        return tuple(observations)

    def _interpret(self, message: dict[str, object]) -> Payload:
        assert self.request is not None
        name = message["event"]
        if name == "ready":
            if self.ready:
                raise ValueError("duplicate ready event")
            self.ready = True
        elif name == "submitted":
            if not self.ready or self.submitted:
                raise ValueError("unexpected submission event")
            self.submitted = True
            return SubmissionObserved(SubmissionState.SUBMITTED)
        elif name in ("input_request", "unrecognized_prompt"):
            if not self.submitted or self.input_id is not None or message.get("id") != "1":
                raise ValueError("unexpected input request")
            self.input_id = uuid5(self.request.attempt.owner.attempt_id, "input:1")
            self.input_kind = (
                InputKind.CLARIFICATION if name == "input_request" else InputKind.UNKNOWN
            )
            return InputRequested(
                self.input_id, self.input_kind, self.input_kind is not InputKind.UNKNOWN
            )
        elif name == "resumed":
            if self.input_id is None or message.get("id") != "1":
                raise ValueError("unexpected input resumption")
            self.input_id = None
            self.input_kind = None
        elif name == "artifact":
            if message.get("path") != str(self.request.workspace.path / "result.txt"):
                raise ValueError("unexpected artifact reference")
            return ArtifactRecorded(
                uuid5(self.request.attempt.owner.attempt_id, "artifact:result.txt")
            )
        elif name == "completed":
            if not self.submitted or self.input_id is not None or self.completed:
                raise ValueError("unexpected completion event")
            self.completed = True
            return CompletionObserved(CompletionState.CONFIRMED)
        elif name == "output_chunk":
            size = message.get("size")
            v.integer(size, "fixture output chunk size", minimum=1)
            assert isinstance(size, int)
            if size > 1024 * 1024:
                raise ValueError("oversized fixture chunk")
            self.raw_remaining = size
        elif name == "idle":
            # A fixture protocol control, never a reply to an approval prompt.
            self.controls.append(b"QUIT\n")
        elif name == "child_started":
            pid = message.get("pid")
            v.integer(pid, "fixture child pid", minimum=1)
            assert isinstance(pid, int)
            self.child_pids.append(pid)
        elif name not in {
            "answer",
            "awaiting_continue",
            "hanging",
            "exiting",
            "startup_failed",
            "cancelled",
            "cancel_ignored",
            "child_started",
            "child_stopped",
            "bye",
            "deadline_exceeded",
            "protocol_error",
        }:
            raise ValueError("unknown fixture event")
        return Diagnostic(f"fixture_{name}", "Fixture protocol event")

    def encode_input(self, response: UserInput) -> bytes:
        assert self.request is not None
        if (
            response.owner != self.request.attempt.owner
            or response.request_id != self.input_id
            or self.input_kind is not InputKind.CLARIFICATION
        ):
            raise ValueError("only a matching recognized request can receive fixture input")
        if any(not char.isprintable() for char in response.content):
            raise ValueError("fixture input must be printable text on one line")
        return f"RESPOND {response.content}\n".encode()

    def take_controls(self) -> tuple[bytes, ...]:
        result = tuple(self.controls)
        self.controls.clear()
        return result
