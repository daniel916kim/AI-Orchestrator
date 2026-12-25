"""Incremental interpreter for the evidence-backed, one-shot Codex exec profile.

Raw bytes belong to the transport's transcript. This adapter emits bounded
metadata only; it never launches tasks, writes records, or accepts artifacts.
"""

import json
from dataclasses import dataclass
from datetime import datetime

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    ClientFailureObserved,
    ClientSessionObserved,
    CommandOutcomeObserved,
    CompletionObserved,
    Diagnostic,
    EventScope,
    EventSource,
    Observation,
    Payload,
    SubmissionObserved,
    UsageReported,
)
from ai_orchestrator.domain.models import Failure, UnsupportedCapability, Usage
from ai_orchestrator.domain.states import CompletionState, SubmissionState
from ai_orchestrator.execution import ExecutionRequest, UserInput

from .base import Invocation
from .codex_profile import (
    FINAL_MESSAGE_FILENAME,
    OBSERVED_CAPABILITIES,
    CodexRequirements,
    prepare_invocation,
)

MAX_LINE_BYTES = 1024 * 1024
MAX_ITEMS = 4096


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate protocol key")
        result[key] = value
    return result


def _invalid_constant(value: str) -> object:
    raise ValueError("non-finite protocol number")


def _identifier(value: object) -> str:
    v.text(value, "client identifier")
    assert isinstance(value, str)
    if len(value) > 256 or not all(char.isprintable() for char in value):
        raise ValueError("invalid client identifier")
    value.encode("utf-8")  # Reject unpaired surrogates before storage serialization.
    return value


@dataclass(slots=True)
class _Item:
    kind: str
    completed: bool = False


class CodexAdapter:
    """One interpreter per attempt; a completed turn is confirmed only at EOF.

    Unknown fields on recognized events are extension data. Unknown event/item
    types and malformed required fields make completion ambiguous. There is no
    allowlist of unobserved top-level extension events. Normal non-JSON stderr
    lines are retained by the transport and produce one diagnostic per stream.
    """

    def __init__(self, requirements: CodexRequirements | None = None) -> None:
        if requirements is None:
            requirements = CodexRequirements()
        if not isinstance(requirements, CodexRequirements):
            raise ValueError("adapter requires CodexRequirements")
        self.requirements = requirements
        self.client_session_id: str | None = None
        self.submission = SubmissionState.NOT_SUBMITTED
        self.completion = CompletionState.NOT_OBSERVED
        self.usage = Usage()
        self.failure: Failure | None = None
        self._scope: EventScope | None = None
        self._buffer = bytearray()
        self._items: dict[str, _Item] = {}
        self._turn_started = False
        self._turn_completed = False
        self._protocol_failed = False
        self._diagnostic_seen = False
        self._eof = False

    def prepare(self, request: ExecutionRequest) -> Invocation:
        if self._scope is not None:
            raise ValueError("use a fresh Codex adapter per attempt")
        if request.continuation_id is not None:
            raise UnsupportedCapability("Codex exec continuation is unsupported")
        OBSERVED_CAPABILITIES.require(*request.required_capabilities)
        invocation = prepare_invocation(
            request.profile,
            requirements=self.requirements,
            prompt=request.task.brief,
            cwd=request.workspace.path,
            final_message=request.workspace.path / FINAL_MESSAGE_FILENAME,
        )
        if request.session.size != invocation.size:
            raise ValueError("session terminal size differs from the tested Codex profile")
        self._scope = EventScope.for_attempt(request.attempt.owner, request.session.id)
        return invocation

    def encode_input(self, response: UserInput) -> bytes:
        raise UnsupportedCapability("one-shot Codex exec does not accept live input")

    def _observe(self, payload: Payload, at: datetime) -> Observation:
        assert self._scope is not None
        return Observation(self._scope, payload, at, EventSource.CLIENT)

    def _failure(self, code: str, message: str, at: datetime) -> Observation:
        failure = Failure(code, message, effects_uncertain=True)
        if self.failure is None:
            self.failure = failure
        return self._observe(ClientFailureObserved(failure), at)

    def _fault(self, code: str, message: str, at: datetime) -> tuple[Observation, ...]:
        if self._protocol_failed:
            return ()
        self._protocol_failed = True
        self._buffer.clear()
        self.completion = CompletionState.AMBIGUOUS
        return (
            self._observe(Diagnostic(code, message), at),
            self._failure(code, message, at),
            self._observe(CompletionObserved(CompletionState.AMBIGUOUS), at),
        )

    def feed(
        self,
        data: bytes,
        *,
        observed_at: datetime,
        eof: bool = False,
    ) -> tuple[Observation, ...]:
        if self._scope is None:
            raise ValueError("adapter must be prepared")
        v.utc(observed_at, "observed_at")
        v.boolean(eof, "eof")
        if not isinstance(data, bytes):
            raise ValueError("adapter data must be bytes")
        if self._eof:
            if data:
                raise ValueError("cannot feed data after EOF")
            return ()
        observations: list[Observation] = []
        if (data or eof) and self.submission is SubmissionState.NOT_SUBMITTED:
            # The prompt was supplied at process launch. Output/EOF without a
            # turn-start record cannot prove that task effects never began.
            self.submission = SubmissionState.UNKNOWN
            observations.append(self._observe(SubmissionObserved(self.submission), observed_at))
        offset = 0
        while offset < len(data) and not self._protocol_failed:
            end = data.find(b"\n", offset)
            stop = len(data) if end == -1 else end
            if len(self._buffer) + stop - offset > MAX_LINE_BYTES:
                observations.extend(
                    self._fault(
                        "codex_line_too_large",
                        "Codex output exceeded the protocol line limit.",
                        observed_at,
                    )
                )
                break
            # Copy at most one bounded record, never an entire arbitrary feed.
            self._buffer.extend(memoryview(data)[offset:stop])
            if end == -1:
                break
            line = bytes(self._buffer)
            self._buffer.clear()
            observations.extend(self._line(line, observed_at))
            offset = end + 1
        if eof:
            if self._buffer and not self._protocol_failed:
                line = bytes(self._buffer)
                self._buffer.clear()
                observations.extend(self._line(line, observed_at))
            if not self._protocol_failed:
                if self._turn_completed:
                    self.completion = CompletionState.CONFIRMED
                    observations.append(
                        self._observe(CompletionObserved(self.completion), observed_at)
                    )
                else:
                    observations.extend(
                        self._fault(
                            "codex_incomplete_stream",
                            "Codex output ended without a valid completed turn.",
                            observed_at,
                        )
                    )
            self._eof = True
        return tuple(observations)

    def _line(self, raw: bytes, at: datetime) -> tuple[Observation, ...]:
        try:
            line = raw.decode("utf-8").strip(" \t\r")
            if not line:
                return ()
            if line[0] not in '{["' and line not in {"null", "true", "false"}:
                if self._diagnostic_seen:
                    return ()
                self._diagnostic_seen = True
                return (
                    self._observe(
                        Diagnostic(
                            "codex_diagnostic",
                            "Non-protocol Codex output retained in the transcript.",
                        ),
                        at,
                    ),
                )
            record: object = json.loads(
                line,
                object_pairs_hook=_pairs,
                parse_constant=_invalid_constant,
            )
            if not isinstance(record, dict) or not isinstance(record.get("type"), str):
                raise ValueError("protocol records require a type")
            return self._record(record, at)
        except (ValueError, RecursionError):
            return self._fault(
                "codex_protocol_error",
                "Malformed, unsupported, or out-of-order Codex protocol output.",
                at,
            )

    def _record(self, record: dict[str, object], at: datetime) -> tuple[Observation, ...]:
        kind = record["type"]
        if kind not in {"error", "turn.failed"} and record.get("error") is not None:
            raise ValueError("unexpected top-level error field")
        if self._turn_completed:
            raise ValueError("protocol output after terminal turn")
        if kind == "thread.started":
            if self.client_session_id is not None or self._turn_started:
                raise ValueError("duplicate/out-of-order thread")
            self.client_session_id = _identifier(record.get("thread_id"))
            return (self._observe(ClientSessionObserved(self.client_session_id), at),)
        if kind == "turn.started":
            if self.client_session_id is None or self._turn_started:
                raise ValueError("turn must start once after thread")
            self._turn_started = True
            self.submission = SubmissionState.SUBMITTED
            return (self._observe(SubmissionObserved(self.submission), at),)
        if kind in {"error", "turn.failed"}:
            return self._fault("codex_client_error", "Codex reported an error or failed turn.", at)
        if not self._turn_started:
            raise ValueError("event before turn start")
        if kind in {"item.started", "item.updated", "item.completed"}:
            return self._item(str(kind), record.get("item"), at)
        if kind == "turn.completed":
            if any(not item.completed for item in self._items.values()):
                raise ValueError("turn completed with unfinished items")
            observations: tuple[Observation, ...] = ()
            if "usage" in record:
                raw_usage = record["usage"]
                if not isinstance(raw_usage, dict):
                    raise ValueError("invalid usage record")
                values: dict[str, int | None] = {}
                for name in Usage.__dataclass_fields__:
                    value = raw_usage.get(name)
                    if value is not None:
                        v.integer(value, "usage counter", minimum=0)
                        assert isinstance(value, int)
                    values[name] = value
                self.usage = Usage(**values)
                observations = (self._observe(UsageReported(self.usage), at),)
            self._turn_completed = True
            return (
                *observations,
                self._observe(
                    Diagnostic(
                        "codex_turn_completed",
                        "Codex turn marker observed; awaiting stream EOF and process evidence.",
                    ),
                    at,
                ),
            )
        raise ValueError("unknown top-level event")

    def _item(self, event: str, value: object, at: datetime) -> tuple[Observation, ...]:
        if not isinstance(value, dict):
            raise ValueError("invalid item record")
        identifier = _identifier(value.get("id"))
        kind = value.get("type")
        if not isinstance(kind, str) or kind not in {
            "agent_message",
            "tool_call",
            "command_execution",
            "file_change",
        }:
            raise ValueError("unknown item type")
        if value.get("error") is not None:
            raise ValueError("unverified item error field")
        if kind == "agent_message":
            if not isinstance(value.get("text"), str) or "status" in value:
                raise ValueError("invalid message shape")
        elif kind == "tool_call":
            _identifier(value.get("tool"))
            if "status" in value:
                raise ValueError("unverified tool-call status")
        elif kind == "file_change":
            changes, status = value.get("changes"), value.get("status")
            if not isinstance(changes, list) or not all(
                isinstance(change, dict)
                and isinstance(change.get("path"), str)
                and change.get("kind") in ("add", "delete", "update")
                for change in changes
            ):
                raise ValueError("invalid file change shape")
            allowed = ("completed", "failed") if event == "item.completed" else ("in_progress",)
            if status not in allowed:
                raise ValueError("invalid file change status")
        else:
            if not isinstance(value.get("command"), str) or not isinstance(
                value.get("aggregated_output"), str
            ):
                raise ValueError("invalid command shape")
            status, exit_code = value.get("status"), value.get("exit_code")
            if not isinstance(status, str):
                raise ValueError("command status must be a string")
            if exit_code is not None:
                v.integer(exit_code, "command exit code")
            if event == "item.completed":
                if status not in {"completed", "failed"} or (
                    status == "completed" and exit_code != 0
                ):
                    raise ValueError("invalid terminal command status")
            elif status != "in_progress" or exit_code is not None:
                raise ValueError("invalid running command status")
        previous = self._items.get(identifier)
        if previous is None:
            if len(self._items) >= MAX_ITEMS:
                raise ValueError("item tracking limit exceeded")
            if event != "item.started" and not (
                event == "item.completed" and kind in {"agent_message", "file_change"}
            ):
                raise ValueError("item update/completion without start")
            previous = _Item(str(kind))
            self._items[identifier] = previous
        elif previous.kind != kind or previous.completed or event == "item.started":
            raise ValueError("duplicate or inconsistent item lifecycle")
        if event == "item.completed":
            previous.completed = True
            if kind == "command_execution":
                code = value.get("exit_code")
                assert code is None or isinstance(code, int)
                outcome = self._observe(
                    CommandOutcomeObserved(identifier, str(value["status"]), code), at
                )
                if value["status"] == "failed":
                    return (
                        outcome,
                        self._failure(
                            "codex_command_failed",
                            "Codex reported a failed tool command; task acceptance is blocked.",
                            at,
                        ),
                    )
                return (outcome,)
            if kind == "file_change" and value["status"] == "failed":
                return (
                    self._failure(
                        "codex_file_change_failed",
                        "Codex reported a failed file change; task acceptance is blocked.",
                        at,
                    ),
                )
        return ()
