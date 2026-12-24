"""Synthetic screen redraws test policy, not real client compatibility."""

import unittest
from dataclasses import replace
from uuid import uuid4

import test_claude_adapter as claude_fixture

from ai_orchestrator.adapters.claude_interactive import (
    CAPABILITIES,
    ClaudeInteractiveAdapter,
    TerminalView,
    validate_profile,
)
from ai_orchestrator.adapters.registry import create_adapter
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.domain.events import (
    ClientFailureObserved,
    CompletionObserved,
    Event,
    EventSource,
    ManualControlObserved,
)
from ai_orchestrator.domain.models import Support
from ai_orchestrator.execution import UserInput

NOW = claude_fixture.NOW


def frame(text: str) -> bytes:
    return b"\x1b[?1049h\x1b[2J\x1b[H" + text.replace("\n", "\r\n").encode()


WRITE = frame(
    "Create file\nresult.txt\n1 manual probe\nDo you want to create result.txt?\n"
    "❯ 1. Yes\n2. Yes, and switch to accept edits\n3. No\nEsc to cancel · Tab to amend"
)
IDLE = frame("\n" * 20 + "────────\n❯\n────────\nmanual mode on · ? for shortcuts")


class InteractiveAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        fixture = claude_fixture.ClaudeAdapterTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.request = replace(
            fixture.request,
            profile=replace(
                fixture.request.profile,
                adapter_kind="claude-interactive",
                capabilities=CAPABILITIES,
            ),
        )

    def adapter(self) -> ClaudeInteractiveAdapter:
        adapter = create_adapter(self.request.profile, TaskRequirements(live_input=True))
        assert isinstance(adapter, ClaudeInteractiveAdapter)
        invocation = adapter.prepare(self.request)
        self.assertNotIn("--print", invocation.arguments)
        self.assertNotIn("--allowedTools", invocation.arguments)
        self.assertIn("--safe-mode", invocation.arguments)
        self.assertEqual(
            invocation.arguments[invocation.arguments.index("--session-id") + 1],
            str(self.request.session.id),
        )
        self.assertTrue(invocation.manual_input and invocation.manual_input.staged_completion)
        return adapter

    def response(self, content: str) -> UserInput:
        return UserInput(uuid4(), self.request.attempt.owner, uuid4(), content)

    def test_split_redraws_select_only_one_current_declared_artifact_write(self) -> None:
        for split in range(len(WRITE) + 1):
            adapter = self.adapter()
            seen = adapter.feed(WRITE[:split], observed_at=NOW)
            seen += adapter.feed(WRITE[split:], observed_at=NOW)
            self.assertEqual(adapter.classify().stage, "write")
            self.assertFalse(any(isinstance(o.payload, CompletionObserved) for o in seen))
            self.assertEqual(adapter.encode_input(self.response("approve-once")), b"\r")
            with self.assertRaises(ValueError):
                adapter.encode_input(self.response("approve-once"))

    def test_no_generic_keys_mode_switching_or_cross_attempt_input(self) -> None:
        adapter = self.adapter()
        adapter.feed(WRITE, observed_at=NOW)
        for value in ("yes", "2", "\r", "\x1b[B\r", "acceptEdits", "exit", "run shell"):
            with self.assertRaises(ValueError):
                adapter.encode_input(self.response(value))
        wrong = replace(
            self.response("approve-once"),
            owner=replace(self.request.attempt.owner, attempt_id=uuid4()),
        )
        with self.assertRaises(ValueError):
            adapter.encode_input(wrong)
        adapter.feed(WRITE.replace(b"result.txt", b".git/config"), observed_at=NOW)
        self.assertEqual(adapter.classify().actions, ())
        with self.assertRaises(ValueError):
            adapter.encode_input(self.response("approve-once"))
        adapter.feed(
            frame(
                "Accessing workspace: /workspace\n❯ No, exit\n"
                "Yes, I trust this folder\nEnter to confirm"
            ),
            observed_at=NOW,
        )
        self.assertEqual(adapter.classify().actions, ())

    def test_output_and_eof_do_not_invent_completion_or_acknowledgement(self) -> None:
        adapter = self.adapter()
        adapter.feed(WRITE, observed_at=NOW)
        adapter.encode_input(self.response("approve-once"))
        seen = adapter.feed(IDLE, observed_at=NOW)
        self.assertEqual(adapter.classify().stage, "idle")
        seen += adapter.feed(b"", observed_at=NOW, eof=True)
        self.assertTrue(all(isinstance(o.payload, ManualControlObserved) for o in seen))
        with self.assertRaises(ValueError):
            adapter.encode_input(self.response("exit"))

    def test_terminal_parser_bounds_escape_state_and_screen_dimensions(self) -> None:
        for data in (
            b"\x1b]" + b"x" * 10000,
            b"\x1b[" + b"1" * 10000,
            b"\xff",
            b"\x1b[?3h",
            b"\xc2\x9d" + b"x" * 10000,
            b"a" + "\u0301".encode() * 10000,
        ):
            view = TerminalView()
            for byte in data:
                view.feed(bytes((byte,)))
            self.assertTrue(view.fault)
            self.assertLessEqual(len(view.pending), 4096)
            self.assertEqual((view.screen.columns, view.screen.lines), (80, 24))
        adapter = self.adapter()
        seen = adapter.feed(b"\xff", observed_at=NOW)
        self.assertTrue(any(isinstance(o.payload, ClientFailureObserved) for o in seen))

        adapter = self.adapter()
        seen = adapter.feed(
            frame("● Write(error.txt)\n  ⎿ Wrote 1 line to error.txt"), observed_at=NOW
        )
        self.assertFalse(any(isinstance(o.payload, ClientFailureObserved) for o in seen))
        self.assertEqual(adapter.classify().actions, ())

    def test_denial_is_failure_and_control_events_roundtrip_without_input_text(self) -> None:
        adapter = self.adapter()
        seen = adapter.feed(WRITE, observed_at=NOW)
        for observation in seen:
            event = observation.record(1)
            self.assertEqual(Event.from_dict(event.to_dict()), event)
            self.assertEqual(event.source, EventSource.CLIENT)
        adapter.encode_input(self.response("deny"))
        seen = adapter.feed(IDLE, observed_at=NOW)
        self.assertTrue(any(isinstance(o.payload, ClientFailureObserved) for o in seen))

    def test_profile_cannot_enable_usage_resume_or_widen_policy(self) -> None:
        validate_profile(self.request.profile, TaskRequirements(live_input=True))
        for requirements in (
            TaskRequirements(usage=True),
            TaskRequirements(resume=True),
            TaskRequirements(deny_network=True),
        ):
            with self.assertRaises(ValueError):
                validate_profile(self.request.profile, requirements)
        with self.assertRaises(ValueError):
            validate_profile(
                replace(
                    self.request.profile,
                    capabilities=replace(CAPABILITIES, usage=Support.SUPPORTED),
                ),
                TaskRequirements(),
            )

    def test_existing_artifacts_and_observed_tool_errors_remain_unaccepted(self) -> None:
        (self.request.workspace.path / "result.txt").write_text("existing\n")
        with self.assertRaises(ValueError):
            self.adapter()
        (self.request.workspace.path / "result.txt").unlink()
        adapter = self.adapter()
        adapter.feed(WRITE, observed_at=NOW)
        seen = adapter.feed(frame("● Read(/outside)\n  ⎿ Error: access denied"), observed_at=NOW)
        self.assertTrue(any(isinstance(o.payload, ClientFailureObserved) for o in seen))
