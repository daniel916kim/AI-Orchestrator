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
    ClientSessionObserved,
    CompletionObserved,
    Event,
    EventSource,
    ManualControlObserved,
    SubmissionObserved,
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
        assert invocation.manual_input is not None
        self.assertTrue(invocation.manual_input.staged_completion)
        self.assertTrue(invocation.manual_input.identity_confirms_startup)
        return adapter

    def response(self, content: str) -> UserInput:
        return UserInput(uuid4(), self.request.attempt.owner, uuid4(), content)

    def test_processing_interface_confirms_startup_without_submission_or_input(self) -> None:
        text = (
            "\n" * 19
            + "✢ Processing…\n"
            + "─" * 80
            + "\n❯\n"
            + "─" * 80
            + "\n  ⏸ manual mode on · esc to interrupt"
        )
        working = b"\x1b[?1049h\x1b[2J\x1b[H" + text.replace("\n", "\r\n").encode()
        for split in range(len(working) + 1):
            adapter = self.adapter()
            seen = adapter.feed(working[:split], observed_at=NOW)
            seen += adapter.feed(working[split:], observed_at=NOW)
            identities = [o.payload for o in seen if isinstance(o.payload, ClientSessionObserved)]
            self.assertEqual(identities, [ClientSessionObserved(str(self.request.session.id))])
            self.assertFalse(
                any(isinstance(o.payload, (SubmissionObserved, CompletionObserved)) for o in seen)
            )
            self.assertEqual(adapter.classify().actions, ())
            with self.assertRaises(ValueError):
                adapter.encode_input(self.response("approve-once"))
            self.assertFalse(
                any(
                    isinstance(o.payload, ClientSessionObserved)
                    for o in adapter.feed(working, observed_at=NOW)
                )
            )
            submitted = adapter.feed(WRITE, observed_at=NOW)
            self.assertEqual(sum(isinstance(o.payload, SubmissionObserved) for o in submitted), 1)

    def test_initial_interface_is_ready_before_model_processing_or_first_write(self) -> None:
        text = (
            "\n" * 19
            + "* Preparing…\n"
            + "─" * 80
            + "\n❯\n"
            + "─" * 80
            + "\n  ⏸ manual mode on · ? for shortcuts · ← for agents"
        )
        data = frame(text)
        for split in range(len(data) + 1):
            adapter = self.adapter()
            seen = adapter.feed(data[:split], observed_at=NOW)
            seen += adapter.feed(data[split:], observed_at=NOW)
            self.assertEqual(sum(isinstance(o.payload, ClientSessionObserved) for o in seen), 1)
            self.assertFalse(
                any(isinstance(o.payload, (SubmissionObserved, CompletionObserved)) for o in seen)
            )
            self.assertEqual(adapter.classify().actions, ())

    def test_startup_identity_requires_complete_recognized_main_screen(self) -> None:
        text = (
            "\n" * 19
            + "✢ Processing…\n"
            + "─" * 80
            + "\n❯\n"
            + "─" * 80
            + "\n  ⏸ manual mode on · esc to interrupt"
        )
        main = b"\x1b[?1049h\x1b[2J\x1b[H" + text.replace("\n", "\r\n").encode()
        for data in (
            main.replace(b"?1049h", b"?1049l"),  # Plain output is not the full-screen interface.
            main.replace("─".encode(), b"-"),
            main.replace(b"esc to interrupt", b"? for shortcuts"),
            main + b"\x1b[",
            b"Claude is ready and working on the proposal.",
        ):
            adapter = self.adapter()
            seen = adapter.feed(data, observed_at=NOW)
            self.assertFalse(any(isinstance(o.payload, ClientSessionObserved) for o in seen))
            self.assertFalse(adapter.submitted)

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

    def test_scrolled_creation_preview_still_requires_exact_file_and_current_menu(self) -> None:
        preview = (
            "\n" * 14
            + " 31 long JSON preview\n"
            + "╌" * 80
            + "\n Do you want to create result.txt?\n ❯ 1. Yes\n"
            + "   2. Yes, and switch to accept edits (auto-approve file edits and common file\n"
            + "      commands) for this session (shift+tab)\n   3. No\n\n"
            + " Esc to cancel · Tab to amend"
        )
        data = frame(preview)
        adapter = self.adapter()
        seen = adapter.feed(data, observed_at=NOW)
        self.assertEqual(adapter.classify().stage, "write")
        self.assertTrue(any(isinstance(o.payload, SubmissionObserved) for o in seen))
        self.assertEqual(adapter.encode_input(self.response("approve-once")), b"\r")
        for changed in (
            data.replace(b"result.txt", b"other.txt"),
            data.replace(b"?1049h", b"?1049l"),
            data.replace("╌".encode(), b"-"),
            data.replace("❯ 1. Yes".encode(), b"1. Yes"),
            data.replace(b"Esc to cancel", b"Unrelated text"),
        ):
            adapter = self.adapter()
            adapter.feed(changed, observed_at=NOW)
            self.assertEqual(adapter.classify().actions, ())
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
