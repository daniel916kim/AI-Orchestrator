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
)
from ai_orchestrator.execution import ExecutionRequest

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
