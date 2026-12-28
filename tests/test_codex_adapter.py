"""Codex protocol fixtures and adversarial streams, without real AI clients."""

import json
import subprocess
import sys
import tempfile
import unittest
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from ai_orchestrator.adapters.base import ClientAdapter, validate_adapter_observations
from ai_orchestrator.adapters.codex import MAX_LINE_BYTES, CodexAdapter
from ai_orchestrator.adapters.codex_profile import (
    FINAL_MESSAGE_FILENAME,
    OBSERVED_CAPABILITIES,
    TESTED_VERSION,
    CodexRequirements,
)
from ai_orchestrator.domain.events import (
    ClientFailureObserved,
    ClientSessionObserved,
    CommandOutcomeObserved,
    CompletionObserved,
    Diagnostic,
    Event,
    EventSource,
    InputRequested,
    Observation,
    SubmissionObserved,
    UsageReported,
)
from ai_orchestrator.domain.models import (
    Artifact,
    Attempt,
    AttemptRef,
    AttemptResult,
    Capability,
    ClientProfile,
    CompletionCriteria,
    Run,
    RunLimits,
    SandboxMode,
    Session,
    Support,
    Task,
    TerminalSize,
    UnsupportedCapability,
    Workspace,
)
from ai_orchestrator.domain.states import CompletionState, ProcessState, SubmissionState, TaskState
from ai_orchestrator.execution import ExecutionRequest, UserInput
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

NOW = datetime(2026, 12, 19, tzinfo=UTC)
FIXTURES = Path(__file__).parent / "fixtures"
SUCCESS = (FIXTURES / "codex_exec_success.jsonl").read_bytes()
DENIED = (FIXTURES / "codex_exec_denied.jsonl").read_bytes()
START = b'{"type":"thread.started","thread_id":"test-session"}\n{"type":"turn.started"}\n'
COMPLETE = b'{"type":"turn.completed"}\n'


def record(value: object) -> bytes:
    return json.dumps(value, ensure_ascii=False).encode() + b"\n"


def command(event: str, *, status: object, code: object, identifier: str = "command") -> bytes:
    return record(
        {
            "type": event,
            "item": {
                "id": identifier,
                "type": "command_execution",
                "command": "safe example command",
                "aggregated_output": "",
                "status": status,
                "exit_code": code,
            },
        }
    )


def message(identifier: str, text: str = "example") -> bytes:
    return record(
        {
            "type": "item.completed",
            "item": {
                "id": identifier,
                "type": "agent_message",
                "text": text,
                "phase": "final_answer",
            },
        }
    )


class CodexAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.workspace_path = self.root / "workspace"
        self.workspace_path.mkdir()
        owner = AttemptRef(uuid4(), uuid4(), uuid4())
        profile = ClientProfile(
            uuid4(),
            "codex",
            Path(sys.executable).resolve(),
            (TESTED_VERSION,),
            OBSERVED_CAPABILITIES,
            SandboxMode.WORKSPACE_WRITE,
        )
        workspace = Workspace(uuid4(), owner, self.workspace_path, "a" * 40, "owned-branch")
        criteria = CompletionCriteria(("result.txt",))
        task = Task(
            owner.task_id, owner.run_id, "Write result.txt", criteria, state=TaskState.READY
        )
        attempt = Attempt(owner, profile.id, workspace.id, criteria)
        self.request = ExecutionRequest(
            task, attempt, workspace, Session(uuid4(), owner), profile, TESTED_VERSION
        )
        self.bounded = CodexRequirements(needs_write=True, forced_cleanup=False)

    def prepared(self, request: ExecutionRequest | None = None) -> CodexAdapter:
        adapter = CodexAdapter(self.bounded)
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch(
                "subprocess.run",
                return_value=subprocess.CompletedProcess(
                    [],
                    0,
                    (TESTED_VERSION + "\n").encode(),
                    b"",
                ),
            ),
        ):
            adapter.prepare(request or self.request)
        return adapter

    def feed(
        self, adapter: CodexAdapter, data: bytes, *, eof: bool = False
    ) -> tuple[Observation, ...]:
        observations = adapter.feed(data, observed_at=NOW, eof=eof)
        validate_adapter_observations(self.request, observations)
        for observation in observations:
            self.assertEqual(observation.source, EventSource.CLIENT)
            self.assertIs(type(observation), Observation)
        return observations

    def test_prepare_implements_contract_uses_gate_and_does_not_launch_task(self) -> None:
        adapter: ClientAdapter = CodexAdapter(self.bounded)
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch(
                "subprocess.run",
                return_value=subprocess.CompletedProcess(
                    [],
                    0,
                    TESTED_VERSION.encode(),
                    b"",
                ),
            ) as launch,
        ):
            invocation = adapter.prepare(self.request)
        self.assertEqual(
            launch.call_args.args[0], [str(self.request.profile.executable), "--version"]
        )
        self.assertEqual(launch.call_count, 1)
        self.assertEqual(invocation.arguments[-1], self.request.task.brief)
        self.assertEqual(
            invocation.arguments[-2], str(self.workspace_path / FINAL_MESSAGE_FILENAME)
        )
        self.assertEqual(invocation.environment, (("TERM", "dumb"),))
        self.assertTrue(invocation.requires_process_exit)
        self.assertEqual(list(self.workspace_path.iterdir()), [])
        with self.assertRaises(ValueError):
            adapter.prepare(self.request)

    def test_default_forced_cleanup_gate_and_live_input_reject_before_version_probe(self) -> None:
        with patch("subprocess.run") as launch, self.assertRaises(UnsupportedCapability):
            CodexAdapter().prepare(self.request)
        launch.assert_not_called()
        response = UserInput(
            uuid4(), self.request.attempt.owner, uuid4(), "never-log-this-response"
        )
        with self.assertRaises(UnsupportedCapability) as error:
            self.prepared().encode_input(response)
        self.assertNotIn(response.content, str(error.exception))

    def test_feed_requires_prepare_and_valid_timestamp(self) -> None:
        with self.assertRaises(ValueError):
            CodexAdapter().feed(SUCCESS, observed_at=NOW)
        with self.assertRaises(ValueError):
            self.prepared().feed(SUCCESS, observed_at=datetime(2026, 12, 19))

    def test_success_emits_session_submission_usage_and_command_evidence(self) -> None:
        adapter = self.prepared()
        observations = self.feed(adapter, SUCCESS)
        self.assertEqual(adapter.client_session_id, "sanitized-client-session")
        self.assertEqual(adapter.submission, SubmissionState.SUBMITTED)
        self.assertEqual(adapter.completion, CompletionState.NOT_OBSERVED)
        self.assertFalse(any(isinstance(o.payload, CompletionObserved) for o in observations))
        observations += self.feed(adapter, b"", eof=True)
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)
        self.assertIsNone(adapter.failure)
        self.assertEqual(adapter.usage.cached_input_tokens, 20)
        self.assertEqual(adapter.usage.cache_write_input_tokens, 5)
        self.assertEqual(adapter.usage.reasoning_output_tokens, 10)
        self.assertTrue(any(isinstance(o.payload, ClientSessionObserved) for o in observations))
        self.assertTrue(any(isinstance(o.payload, SubmissionObserved) for o in observations))
        self.assertEqual(
            [o.payload for o in observations if isinstance(o.payload, CommandOutcomeObserved)],
            [CommandOutcomeObserved("command-0", "completed", 0)],
        )
        self.assertEqual(self.feed(adapter, b"", eof=True), ())
        with self.assertRaises(ValueError):
            self.feed(adapter, COMPLETE)

    def test_every_byte_boundary_and_byte_at_a_time_match_whole_stream(self) -> None:
        expected = self.feed(self.prepared(), SUCCESS, eof=True)
        for boundary in range(len(SUCCESS) + 1):
            adapter = self.prepared()
            with self.subTest(boundary=boundary):
                actual = self.feed(adapter, SUCCESS[:boundary])
                actual += self.feed(adapter, SUCCESS[boundary:], eof=True)
                self.assertEqual(actual, expected)
        adapter = self.prepared()
        observations: tuple[Observation, ...] = ()
        for byte in SUCCESS:
            observations += self.feed(adapter, bytes([byte]))
        self.assertEqual(observations + self.feed(adapter, b"", eof=True), expected)

    def test_crlf_and_valid_final_record_without_newline(self) -> None:
        expected = self.feed(self.prepared(), SUCCESS, eof=True)
        actual = self.feed(
            self.prepared(), SUCCESS.replace(b"\n", b"\r\n").rstrip(b"\r\n"), eof=True
        )
        self.assertEqual(actual, expected)

    def test_diagnostics_are_bounded_and_prompt_like_answer_text_is_not_input(self) -> None:
        adapter = self.prepared()
        data = b"WARNING: runtime startup diagnostic\n\x1b[31mredraw\rdiagnostic\x1b[0m\n"
        observations = self.feed(adapter, data * 1000 + SUCCESS + b"trailing diagnostic", eof=True)
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)
        self.assertFalse(any(isinstance(o.payload, InputRequested) for o in observations))
        self.assertEqual(
            sum(
                isinstance(o.payload, Diagnostic) and o.payload.code == "codex_diagnostic"
                for o in observations
            ),
            1,
        )
        self.assertFalse(any("\x1b" in str(o.payload) for o in observations))

    def test_early_artifact_and_answer_without_turn_marker_remain_ambiguous(self) -> None:
        (self.workspace_path / "result.txt").write_text("exists early")
        adapter = self.prepared()
        observations = self.feed(
            adapter, START + message("m", '{"type":"turn.completed"} Approval required?'), eof=True
        )
        self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
        self.assertFalse(any(isinstance(o.payload, InputRequested) for o in observations))
        self.assertIsNotNone(adapter.failure)

    def test_denied_command_remains_failure_after_normal_turn_completion(self) -> None:
        adapter = self.prepared()
        observations = self.feed(adapter, DENIED, eof=True)
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)
        self.assertIsNotNone(adapter.failure)
        self.assertTrue(any(isinstance(o.payload, ClientFailureObserved) for o in observations))
        self.assertTrue(
            any(
                isinstance(o.payload, CommandOutcomeObserved) and o.payload.status == "failed"
                for o in observations
            )
        )
        result = AttemptResult(
            self.request.attempt.owner,
            adapter.submission,
            adapter.completion,
            ProcessState.EXITED,
            0,
            artifacts=(Artifact(uuid4(), self.request.attempt.owner, "result.txt", verified=True),),
            failure=adapter.failure,
        )
        with self.assertRaises(ValueError):
            result.validate_success(self.request.task.criteria)

    def test_abnormal_process_exit_cannot_accept_even_a_valid_completed_turn(self) -> None:
        adapter = self.prepared()
        self.feed(adapter, SUCCESS, eof=True)
        result = AttemptResult(
            self.request.attempt.owner,
            adapter.submission,
            adapter.completion,
            ProcessState.EXITED,
            23,
            artifacts=(Artifact(uuid4(), self.request.attempt.owner, "result.txt", verified=True),),
        )
        with self.assertRaises(ValueError):
            result.validate_success(self.request.task.criteria)

    def test_unknown_event_item_and_malformed_shapes_make_stream_permanently_ambiguous(
        self,
    ) -> None:
        invalid = (
            record({"type": "unknown.extension"}),
            record({"type": "input.requested"}),
            record({"type": "item.completed", "item": {"id": "m", "type": "unknown_item"}}),
            record({"type": "item.completed", "item": {"id": "m", "type": [], "text": "x"}}),
            record({"type": "item.completed", "item": None}),
            record({"type": 1}),
            record([]),
            record({"not_type": "turn.completed"}),
            b'{"type":broken}\n',
            b"\xff\n",
            b'{"type":"turn.completed","type":"turn.completed"}\n',
            record({"type": "turn.completed", "usage": {"input_tokens": -1}}),
            record({"type": "turn.completed", "usage": {"input_tokens": True}}),
            b'{"type":"turn.completed","usage":{"input_tokens":NaN}}\n',
            record({"type": "turn.completed", "usage": []}),
            record({"type": "turn.completed", "error": {"message": "failed"}}),
        )
        for bad in invalid:
            with self.subTest(record=bad[:100]):
                adapter = self.prepared()
                observations = self.feed(adapter, START + bad + COMPLETE, eof=True)
                self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
                self.assertEqual(
                    sum(isinstance(o.payload, CompletionObserved) for o in observations), 1
                )
                self.assertFalse(any(isinstance(o.payload, InputRequested) for o in observations))

    def test_duplicate_conflicting_or_out_of_order_lifecycle_never_confirms(self) -> None:
        for stream in (
            COMPLETE,
            b'{"type":"turn.started"}\n' + COMPLETE,
            START + START + COMPLETE,
            START + b'{"type":"turn.started"}\n' + COMPLETE,
            START + COMPLETE + COMPLETE,
            START + COMPLETE + record({"type": "turn.failed"}),
            START + COMPLETE + message("late"),
            START + record({"type": "error"}) + COMPLETE,
        ):
            with self.subTest(stream=stream):
                adapter = self.prepared()
                self.feed(adapter, stream, eof=True)
                self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)

    def test_incomplete_duplicate_and_inconsistent_items_block_completion(self) -> None:
        started = command("item.started", status="in_progress", code=None)
        done = command("item.completed", status="completed", code=0)
        for body in (
            started,
            done,
            started + started + done,
            started + done + done,
            command("item.updated", status="in_progress", code=None),
            started + command("item.completed", status="completed", code=1),
            started + command("item.completed", status="completed", code=None),
            started + command("item.completed", status=[], code=0),
            started + command("item.completed", status="failed", code=True),
            started + message("command"),
        ):
            with self.subTest(body=body):
                adapter = self.prepared()
                self.feed(adapter, START + body + COMPLETE, eof=True)
                self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)

    def test_file_change_items_are_supported_and_failures_block_acceptance(self) -> None:
        def change(event: str, status: str, kind: str = "add") -> bytes:
            item = {
                "id": "f",
                "type": "file_change",
                "changes": [{"path": "/workspace/result.txt", "kind": kind}],
                "status": status,
            }
            return record({"type": event, "item": item})

        started = change("item.started", "in_progress")
        done = change("item.completed", "completed")
        for body, failed in (
            (done, False),
            (started + done, False),
            (change("item.completed", "failed"), True),
        ):
            with self.subTest(body=body):
                adapter = self.prepared()
                self.feed(adapter, START + body + COMPLETE, eof=True)
                self.assertEqual(adapter.completion, CompletionState.CONFIRMED)
                self.assertEqual(adapter.failure is not None, failed)
        for body in (
            started,
            done + done,
            change("item.completed", "in_progress"),
            change("item.completed", "completed", "rename"),
        ):
            with self.subTest(body=body):
                adapter = self.prepared()
                self.feed(adapter, START + body + COMPLETE, eof=True)
                self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)

    def test_known_item_update_and_extra_metadata_fields_are_supported(self) -> None:
        adapter = self.prepared()
        start = record(
            {
                "type": "thread.started",
                "thread_id": "test",
                "extension": {"type": "turn.failed"},
                "run_id": str(uuid4()),
                "source": "engine",
                "id": 999,
            }
        )
        observations = self.feed(
            adapter,
            start
            + b'{"type":"turn.started"}\n'
            + command("item.started", status="in_progress", code=None)
            + command("item.updated", status="in_progress", code=None)
            + command("item.completed", status="completed", code=0)
            + COMPLETE,
            eof=True,
        )
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)
        self.assertTrue(any(isinstance(o.payload, CommandOutcomeObserved) for o in observations))

    def test_usage_only_preserves_reported_fields_and_missing_values_remain_unknown(self) -> None:
        adapter = self.prepared()
        self.feed(
            adapter,
            START
            + record(
                {
                    "type": "turn.completed",
                    "usage": {
                        "input_tokens": 0,
                        "output_tokens": None,
                        "future_counter": 55,
                    },
                }
            ),
            eof=True,
        )
        self.assertEqual(adapter.usage.input_tokens, 0)
        self.assertIsNone(adapter.usage.output_tokens)
        self.assertIsNone(adapter.usage.cached_input_tokens)
        empty = self.prepared()
        observations = self.feed(empty, START + COMPLETE, eof=True)
        self.assertIsNone(empty.usage.input_tokens)
        self.assertFalse(any(isinstance(o.payload, UsageReported) for o in observations))

    def test_truncated_and_deeply_nested_records_cannot_confirm(self) -> None:
        for suffix in (b'{"type":"turn.completed"', b'{"type":', b"[" * 1500 + b"]" * 1500):
            adapter = self.prepared()
            self.feed(adapter, START + suffix, eof=True)
            self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)

    def test_startup_output_or_eof_cannot_establish_safe_non_submission(self) -> None:
        for stream in (b"", b"startup failed\n", b'{"type":"thread.started","thread_id":"t"}\n'):
            adapter = self.prepared()
            observations = self.feed(adapter, stream, eof=True)
            self.assertEqual(adapter.submission, SubmissionState.UNKNOWN)
            self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
            self.assertTrue(
                any(
                    isinstance(o.payload, SubmissionObserved)
                    and o.payload.state is SubmissionState.UNKNOWN
                    for o in observations
                )
            )

    def test_oversized_lines_and_item_limit_bound_retained_state(self) -> None:
        adapter = self.prepared()
        observations = self.feed(adapter, b"x" * (MAX_LINE_BYTES + 1))
        self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
        self.assertFalse(adapter._buffer)
        self.assertEqual(self.feed(adapter, b"ignored" * 10000), ())
        self.assertEqual(self.feed(adapter, SUCCESS, eof=True), ())
        self.assertTrue(any(isinstance(o.payload, ClientFailureObserved) for o in observations))
        adapter = self.prepared()
        with patch("ai_orchestrator.adapters.codex.MAX_ITEMS", 2):
            self.feed(
                adapter, START + message("m1") + message("m2") + message("m3") + COMPLETE, eof=True
            )
        self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
        self.assertEqual(len(adapter._items), 2)

    def test_unknown_identifier_encoding_and_unobserved_tool_status_are_rejected(self) -> None:
        for value in ("x" * 257, "bad\x1bvalue", "bad\ud800value"):
            adapter = self.prepared()
            stream = json.dumps({"type": "thread.started", "thread_id": value}).encode() + b"\n"
            self.feed(adapter, stream, eof=True)
            self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
        adapter = self.prepared()
        self.feed(
            adapter,
            START
            + record(
                {
                    "type": "item.completed",
                    "item": {
                        "id": "t",
                        "type": "tool_call",
                        "tool": "exec_command",
                        "status": "failed",
                    },
                }
            ),
            eof=True,
        )
        self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)

    def test_observations_persist_but_adapter_does_not_mutate_session_or_attempt(self) -> None:
        with Database(self.root / "state") as database:
            store = Store(database)
            workspace = replace(
                self.request.workspace, path=database.paths.directory("workspaces/attempt")
            )
            request = replace(self.request, workspace=workspace)
            store.runs.add(Run(request.task.run_id, "a goal", RunLimits(2, 1800, 1024), NOW))
            store.tasks.add_many((replace(request.task, state=TaskState.PENDING),), at=NOW)
            store.profiles.add(request.profile)
            store.attempts.create(request.attempt, workspace, request.session, at=NOW)
            adapter = self.prepared(request)
            observations = adapter.feed(SUCCESS, observed_at=NOW, eof=True)
            validate_adapter_observations(request, observations)
            persisted = tuple(store.events.append(observation) for observation in observations)
            replay = store.events.list(request.task.run_id)
            self.assertEqual(replay[-len(persisted) :], persisted)
            self.assertEqual(store.sessions.get(request.session.id), request.session)
            self.assertEqual(store.attempts.get(request.attempt.owner.attempt_id), request.attempt)
            for event in persisted:
                self.assertEqual(Event.from_dict(json.loads(json.dumps(event.to_dict()))), event)

    def test_capability_and_terminal_requirements_cannot_bypass_preflight(self) -> None:
        with self.assertRaises(ValueError):
            self.prepared(
                replace(
                    self.request, session=replace(self.request.session, size=TerminalSize(30, 100))
                )
            )
        profile = replace(
            self.request.profile,
            capabilities=replace(OBSERVED_CAPABILITIES, usage=Support.SUPPORTED),
        )
        self.prepared(
            replace(self.request, profile=profile, required_capabilities=(Capability.USAGE,))
        )
