"""Integrated fake client → shared PTY → adapter → SQLite → result checks."""

import os
import signal
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

from fixtures.fake_lifecycle import FakeLifecycle

from ai_orchestrator.domain.events import validate_event_order
from ai_orchestrator.domain.models import InputKind, InputStatus
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    SubmissionState,
    TaskState,
)
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store
from ai_orchestrator.transport.pty import PtyTransport
from ai_orchestrator.transport.transcripts import manifest
from scripts.codex_pty_spike import PtySpike


class LifecycleTests(unittest.TestCase):
    def assert_clean(self, lifecycle: FakeLifecycle) -> None:
        transport = lifecycle.transport
        self.assertTrue(transport.closed)
        self.assertEqual(
            (transport.master, transport.status_fd, transport.control_fd), (-1, -1, -1)
        )
        self.assertFalse(transport.selector.get_map())
        assert transport.process is not None and transport.owned_group is not None
        self.assertIsNotNone(transport.process.returncode)
        self.assertEqual(lifecycle.adapter.received_bytes, transport.total_output)
        for pid in (transport.process.pid, transport.client_pid, *lifecycle.adapter.child_pids):
            if pid is not None:
                with self.assertRaises(ProcessLookupError):
                    os.kill(pid, 0)
        with patch("ai_orchestrator.transport.process.os.killpg") as kill:
            self.assertFalse(transport.owned_group.signal(signal.SIGTERM))
            kill.assert_not_called()
        self.assertEqual(lifecycle.launch_count, 1)
        self.assertEqual(sum(event["event"] == "pty_started" for event in transport.events), 1)
        self.assertEqual(
            lifecycle.db.connection.execute(
                "SELECT count(*) FROM attempts WHERE task_id=?", (str(lifecycle.task.id),)
            ).fetchone()[0],
            1,
        )

    def test_repeated_input_lifecycle_survives_storage_reopen(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            for index in range(3):
                with self.subTest(repetition=index):
                    with FakeLifecycle(root, "input-wait") as lifecycle:
                        lifecycle.until("fixture_ready")
                        while lifecycle.attempt.pending_input_id is None:
                            lifecycle.pump()
                        request = lifecycle.store.inputs.get(lifecycle.attempt.pending_input_id)
                        self.assertEqual(lifecycle.task.state, TaskState.WAITING_FOR_INPUT)
                        self.assertEqual(lifecycle.attempt.state, AttemptState.WAITING_FOR_INPUT)
                        self.assertEqual(lifecycle.clock.waiting_request_id, request.id)
                        with self.assertRaises(ValueError):
                            lifecycle.reply("invalid\nresponse")
                        self.assertIsNone(lifecycle.store.inputs.get(request.id).input_owner_id)
                        lifecycle.reply("private-response-never-log-this")
                        with self.assertRaises(ValueError):
                            lifecycle.reply("duplicate")
                        result = lifecycle.collect_result()
                        self.assertEqual(result.completion, CompletionState.CONFIRMED)
                        self.assertTrue(result.artifacts[0].verified)
                        self.assertEqual(lifecycle.task.state, TaskState.SUCCEEDED)
                        self.assertIsNone(lifecycle.clock.waiting_request_id)
                        self.assertEqual(
                            lifecycle.store.inputs.get(request.id).status, InputStatus.RESPONDED
                        )
                        self.assertEqual(lifecycle.session.state, ProcessState.EXITED)
                        events = lifecycle.store.events.list(lifecycle.run.id)
                        validate_event_order(events)
                        self.assertIn("input_resolved", [event.kind.value for event in events])
                        for path in lifecycle.transport.config.output_dir.iterdir():
                            self.assertNotIn(b"private-response-never-log-this", path.read_bytes())
                        for row in lifecycle.db.connection.execute(
                            "SELECT payload FROM events "
                            "UNION ALL SELECT payload FROM input_requests"
                        ):
                            self.assertNotIn("private-response-never-log-this", row[0])
                        self.assert_clean(lifecycle)
                        state_dir = lifecycle.db.state_dir
                        task_id, attempt_id, run_id = (
                            lifecycle.task.id,
                            lifecycle.ref.attempt_id,
                            lifecycle.run.id,
                        )
                    with Database(state_dir) as reopened:
                        store = Store(reopened)
                        self.assertEqual(store.tasks.get(task_id).state, TaskState.SUCCEEDED)
                        self.assertEqual(store.attempts.get(attempt_id).result, result)
                        self.assertEqual(store.events.list(run_id), events)

    def test_artifact_and_answer_text_do_not_complete_work(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with FakeLifecycle(Path(directory).resolve(), "early-artifact") as lifecycle:
                lifecycle.until("fixture_awaiting_continue")
                self.assertIsNotNone(lifecycle.artifact)
                assert lifecycle.artifact is not None
                self.assertFalse(lifecycle.store.artifacts.get(lifecycle.artifact.id).verified)
                self.assertEqual(lifecycle.attempt.state, AttemptState.RUNNING)
                self.assertEqual(lifecycle.attempt.completion, CompletionState.NOT_OBSERVED)
                self.assertIsNone(lifecycle.transport.returncode)
                lifecycle.transport.send(b"CONTINUE\n")
                result = lifecycle.collect_result()
                self.assertIsNone(result.failure)
                self.assertEqual(lifecycle.task.state, TaskState.SUCCEEDED)
                self.assert_clean(lifecycle)

    def test_missing_or_ambiguous_completion_is_not_retried(self) -> None:
        for scenario in ("ambiguous-completion", "abrupt-exit", "exit-without-artifact"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                with FakeLifecycle(Path(directory).resolve(), scenario) as lifecycle:
                    result = lifecycle.collect_result()
                    self.assertEqual(result.submission, SubmissionState.SUBMITTED)
                    self.assertEqual(result.completion, CompletionState.AMBIGUOUS)
                    self.assertEqual(lifecycle.attempt.state, AttemptState.INTERRUPTED)
                    assert result.failure is not None
                    self.assertTrue(result.failure.effects_uncertain)
                    if scenario == "ambiguous-completion":
                        self.assertEqual(result.exit_code, 0)
                        self.assertTrue(result.artifacts[0].verified)
                    self.assert_clean(lifecycle)

    def test_startup_failure_has_no_submission_and_no_retry(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with FakeLifecycle(Path(directory).resolve(), "startup-failure") as lifecycle:
                result = lifecycle.collect_result()
                self.assertEqual(result.submission, SubmissionState.NOT_SUBMITTED)
                self.assertEqual(result.exit_code, 17)
                self.assertEqual(lifecycle.attempt.state, AttemptState.FAILED)
                assert result.failure is not None
                self.assertFalse(result.failure.effects_uncertain)
                self.assert_clean(lifecycle)

    def test_cancel_running_and_waiting_work(self) -> None:
        for scenario in ("hang", "input-wait", "unknown-input", "ignore-first-cancel"):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                with FakeLifecycle(Path(directory).resolve(), scenario) as lifecycle:
                    if scenario == "hang":
                        lifecycle.until("fixture_hanging")
                    elif scenario == "ignore-first-cancel":
                        lifecycle.until("fixture_child_started")
                    else:
                        while lifecycle.attempt.pending_input_id is None:
                            lifecycle.pump()
                        if scenario == "unknown-input":
                            request = lifecycle.store.inputs.get(lifecycle.attempt.pending_input_id)
                            self.assertEqual(request.kind, InputKind.UNKNOWN)
                            self.assertIsNone(lifecycle.clock.waiting_request_id)
                            with self.assertRaises(ValueError):
                                lifecycle.reply("do not automatically accept unknown prompts")
                    result = lifecycle.cancel()
                    self.assertEqual(lifecycle.attempt.state, AttemptState.CANCELLED)
                    self.assertNotEqual(lifecycle.task.state, TaskState.SUCCEEDED)
                    self.assertEqual(lifecycle.store.inputs.pending(lifecycle.run.id), ())
                    assert result.failure is not None
                    self.assertTrue(result.failure.effects_uncertain)
                    self.assert_clean(lifecycle)

    def test_raw_chunks_and_backpressure_with_truncated_capture(self) -> None:
        for scenario, cap in (
            ("split-output", 1024 * 1024),
            ("output-burst", 128),
            ("misleading-prompt", 1024 * 1024),
            ("persistent", 1024 * 1024),
        ):
            with self.subTest(scenario=scenario), tempfile.TemporaryDirectory() as directory:
                with FakeLifecycle(Path(directory).resolve(), scenario, cap=cap) as lifecycle:
                    result = lifecycle.collect_result()
                    self.assertIsNone(result.failure)
                    self.assertEqual(lifecycle.task.state, TaskState.SUCCEEDED)
                    if scenario == "output-burst":
                        self.assertTrue(lifecycle.transport.truncated)
                        self.assertLessEqual(
                            manifest(lifecycle.transport.config.output_dir)["retained_bytes"], cap
                        )
                        self.assertTrue(
                            any(
                                event.kind.value == "output_recorded"
                                and getattr(event.payload, "truncated", False)
                                for event in lifecycle.store.events.list(lifecycle.run.id)
                            )
                        )
                    self.assert_clean(lifecycle)

    def test_deadline_interrupts_without_relaunching(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            with FakeLifecycle(Path(directory).resolve(), "hang", timeout=1) as lifecycle:
                result = lifecycle.collect_result()
                self.assertIn("driver_deadline", lifecycle.diagnostics)
                self.assertIsNotNone(result.failure)
                self.assertNotEqual(lifecycle.task.state, TaskState.SUCCEEDED)
                self.assert_clean(lifecycle)

    def test_spike_console_uses_the_library_transport(self) -> None:
        self.assertIs(PtySpike.pump, PtyTransport.pump)
        self.assertIs(PtySpike.close, PtyTransport.close)


if __name__ == "__main__":
    unittest.main()
