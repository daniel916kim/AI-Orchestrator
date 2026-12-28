"""Bounded interpreter for the verified one-shot Claude print protocol.

The transcript retains final answer text. Only structured client observations
cross this boundary; answer text cannot request input or establish completion.
"""

import json
import re
from datetime import datetime

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    ClientFailureObserved,
    ClientSessionObserved,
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
from .claude_profile import OBSERVED_CAPABILITIES, TESTED_VERSION, prepare_invocation
from .requirements import TaskRequirements

MAX_LINE_BYTES = 1024 * 1024
MAX_RECORDS = 4096
_CSI = re.compile(r"\x1b\[[0-?]*[ -/]*[@-~]")


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate key")
        result[key] = value
    return result


def _invalid_constant(value: str) -> object:
    raise ValueError("non-finite number")


def _identifier(value: object) -> str:
    v.text(value, "client identifier")
    assert isinstance(value, str)
    if len(value) > 256 or not value.isprintable():
        raise ValueError("invalid identifier")
    value.encode("utf-8")
    return value


class ClaudeAdapter:
    def __init__(self, requirements: TaskRequirements | None = None) -> None:
        self.requirements = requirements or TaskRequirements()
        if not isinstance(self.requirements, TaskRequirements):
            raise ValueError("adapter requires TaskRequirements")
        self._scope: EventScope | None = None
        self._buffer = bytearray()
        self._eof = False
        self._failed = False
        self._diagnostic = False
        self._initialized = False
        self._result = False
        self._records = 0
        self._ids: set[str] = set()
        self._tools: dict[str, bool] = {}
        self._enabled_tools: frozenset[str] = frozenset()
        self.client_session_id: str | None = None
        self.submission = SubmissionState.NOT_SUBMITTED
        self.completion = CompletionState.NOT_OBSERVED
        self.usage = Usage()

    def prepare(self, request: ExecutionRequest) -> Invocation:
        if self._scope is not None or request.continuation_id is not None:
            raise ValueError("Claude requires a fresh one-shot adapter")
        OBSERVED_CAPABILITIES.require(*request.required_capabilities)
        invocation = prepare_invocation(
            request.profile,
            requirements=self.requirements,
            prompt=request.task.brief,
            cwd=request.workspace.path,
            size=request.session.size,
        )
        self._scope = EventScope.for_attempt(request.attempt.owner, request.session.id)
        return invocation

    def encode_input(self, response: UserInput) -> bytes:
        raise UnsupportedCapability("Claude print does not accept live input")

    def _observe(self, payload: Payload, at: datetime) -> Observation:
        assert self._scope is not None
        return Observation(self._scope, payload, at, EventSource.CLIENT)

    def _fault(self, code: str, at: datetime) -> tuple[Observation, ...]:
        if self._failed:
            return ()
        self._failed = True
        self._buffer.clear()
        self.completion = CompletionState.AMBIGUOUS
        message = "Claude protocol evidence is uncertain; inspect the retained transcript."
        return (
            self._observe(Diagnostic(code, message), at),
            self._observe(
                ClientFailureObserved(Failure(code, message, effects_uncertain=True)), at
            ),
            self._observe(CompletionObserved(self.completion), at),
        )

    def feed(
        self, data: bytes, *, observed_at: datetime, eof: bool = False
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
            self.submission = SubmissionState.UNKNOWN
            observations.append(self._observe(SubmissionObserved(self.submission), observed_at))
        offset = 0
        while offset < len(data) and not self._failed:
            end = data.find(b"\n", offset)
            stop = len(data) if end == -1 else end
            if len(self._buffer) + stop - offset > MAX_LINE_BYTES:
                observations.extend(self._fault("claude_line_too_large", observed_at))
                break
            self._buffer.extend(memoryview(data)[offset:stop])
            if end == -1:
                break
            line = bytes(self._buffer)
            self._buffer.clear()
            observations.extend(self._line(line, observed_at))
            offset = end + 1
        if eof:
            if self._buffer and not self._failed:
                line = bytes(self._buffer)
                self._buffer.clear()
                observations.extend(self._line(line, observed_at))
            if not self._failed:
                if not self._result:
                    observations.extend(self._fault("claude_incomplete_stream", observed_at))
                else:
                    self.completion = CompletionState.CONFIRMED
                    observations.append(
                        self._observe(CompletionObserved(self.completion), observed_at)
                    )
            self._eof = True
        return tuple(observations)

    def _line(self, raw: bytes, at: datetime) -> tuple[Observation, ...]:
        try:
            line = _CSI.sub("", raw.decode("utf-8")).strip(" \t\r")
            if not line:
                return ()
            self._records += 1
            if self._records > MAX_RECORDS:
                raise ValueError("record limit")
            if line[0] not in '{["-0123456789' and line not in {"null", "true", "false"}:
                if self._diagnostic:
                    return ()
                self._diagnostic = True
                return (
                    self._observe(
                        Diagnostic(
                            "claude_diagnostic", "Non-protocol output retained in the transcript."
                        ),
                        at,
                    ),
                )
            record = json.loads(line, object_pairs_hook=_pairs, parse_constant=_invalid_constant)
            if not isinstance(record, dict):
                raise ValueError("invalid record")
            return self._record(record, at)
        except (ValueError, TypeError, RecursionError, UnicodeError):
            return self._fault("claude_protocol_error", at)

    def _record(self, record: dict[str, object], at: datetime) -> tuple[Observation, ...]:
        if self._result or record.get("error") is not None:
            raise ValueError("contradictory record")
        session = _identifier(record.get("session_id"))
        if self.client_session_id is None:
            self.client_session_id = session
        if session != self.client_session_id:
            raise ValueError("session changed")
        identifier = _identifier(record.get("uuid"))
        if identifier in self._ids:
            raise ValueError("duplicate record")
        self._ids.add(identifier)
        if record.get("parent_tool_use_id") is not None:
            raise ValueError("unexpected delegated session")
        kind = record.get("type")
        if kind == "system":
            subtype = record.get("subtype")
            if subtype == "ui_invalidate":
                return ()  # Observed control-only event, including before init.
            if subtype == "thinking_tokens" and self._initialized:
                for name in ("estimated_tokens", "estimated_tokens_delta"):
                    count = record.get(name)
                    if type(count) is not int or count < 0:
                        raise ValueError("invalid thinking progress")
                return ()  # Progress only; not evidence that the task was consumed.
            if subtype != "init" or self._initialized:
                raise ValueError("unsupported system event")
            if record.get("claude_code_version") != TESTED_VERSION.split()[0]:
                raise ValueError("unexpected version")
            tools = record.get("tools")
            if not isinstance(tools, list) or any(
                t not in ("Read", "Write", "Edit") for t in tools
            ):
                raise ValueError("unexpected enabled tools")
            if record.get("mcp_servers") != [] or record.get("skills") != []:
                raise ValueError("unexpected extensions")
            self._enabled_tools = frozenset(tools)
            self._initialized = True
            return (self._observe(ClientSessionObserved(session), at),)
        if not self._initialized:
            raise ValueError("event before init")
        if kind == "rate_limit_event":
            if not isinstance(record.get("rate_limit_info"), dict):
                raise ValueError("invalid rate limit event")
            return ()
        if kind in {"assistant", "user"}:
            message = record.get("message")
            if not isinstance(message, dict) or message.get("role") != kind:
                raise ValueError("invalid message")
            content = message.get("content")
            if not isinstance(content, list) or not content:
                raise ValueError("invalid content")
            for block in content:
                if not isinstance(block, dict):
                    raise ValueError("invalid block")
                block_kind = block.get("type")
                if kind == "assistant" and block_kind in {"text", "thinking"}:
                    if not isinstance(block.get(str(block_kind)), str):
                        raise ValueError("invalid text")
                elif kind == "assistant" and block_kind == "tool_use":
                    identifier = _identifier(block.get("id"))
                    if (
                        len(self._tools) >= MAX_RECORDS
                        or identifier in self._tools
                        or block.get("name") not in self._enabled_tools
                    ):
                        raise ValueError("duplicate or unsupported tool")
                    if not isinstance(block.get("input"), dict):
                        raise ValueError("invalid tool input")
                    self._tools[identifier] = False
                elif kind == "user" and block_kind == "tool_result":
                    identifier = _identifier(block.get("tool_use_id"))
                    if identifier not in self._tools or self._tools[identifier]:
                        raise ValueError("unexpected tool result")
                    if block.get("is_error", False) is not False:
                        return self._fault("claude_tool_failed", at)
                    if not isinstance(block.get("content"), (str, list)):
                        raise ValueError("invalid tool result content")
                    self._tools[identifier] = True
                else:
                    raise ValueError("unsupported content block")
            if self.submission is not SubmissionState.SUBMITTED:
                self.submission = SubmissionState.SUBMITTED
                return (self._observe(SubmissionObserved(self.submission), at),)
            return ()
        if kind != "result":
            raise ValueError("unknown event")
        if record.get("permission_denials") != []:
            return self._fault("claude_permission_denied", at)
        if (
            record.get("subtype") != "success"
            or record.get("is_error") is not False
            or record.get("terminal_reason") != "completed"
        ):
            return self._fault("claude_client_error", at)
        if (
            self.submission is not SubmissionState.SUBMITTED
            or not all(self._tools.values())
            or not isinstance(record.get("result"), str)
        ):
            raise ValueError("unconfirmed submission or unfinished tools")
        if (
            record.get("api_error_status") is not None
            or type(record.get("safety_stops", 0)) is not int
            or record.get("safety_stops", 0) != 0
            or record.get("stop_reason", "end_turn") != "end_turn"
        ):
            raise ValueError("contradictory terminal evidence")
        usage = record.get("usage")
        if not isinstance(usage, dict):
            raise ValueError("invalid usage")
        details = usage.get("output_tokens_details", {})
        if not isinstance(details, dict):
            raise ValueError("invalid token details")
        self.usage = Usage(
            input_tokens=usage.get("input_tokens"),
            output_tokens=usage.get("output_tokens"),
            cached_input_tokens=usage.get("cache_read_input_tokens"),
            cache_write_input_tokens=usage.get("cache_creation_input_tokens"),
            reasoning_output_tokens=details.get("thinking_tokens"),
        )
        self._result = True
        return (
            self._observe(UsageReported(self.usage), at),
            self._observe(
                Diagnostic(
                    "claude_result_observed",
                    "Claude result observed; awaiting EOF and process evidence.",
                ),
                at,
            ),
        )
