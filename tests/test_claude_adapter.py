"""Sanitized Claude protocol replay and synthetic adversarial mutations; no client login."""

import json
import unittest
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch

import test_codex_adapter as codex_fixture

from ai_orchestrator.adapters.base import validate_adapter_observations
from ai_orchestrator.adapters.claude import MAX_LINE_BYTES, MAX_RECORDS, ClaudeAdapter
from ai_orchestrator.adapters.claude_profile import OBSERVED_CAPABILITIES, TESTED_VERSION
from ai_orchestrator.adapters.registry import create_adapter, validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.domain.events import (
    ClientFailureObserved,
    CompletionObserved,
    InputRequested,
    Observation,
)
from ai_orchestrator.domain.models import ContainerSettings, CredentialLayout, UnsupportedCapability
from ai_orchestrator.domain.states import CompletionState, SubmissionState

NOW = codex_fixture.NOW
record = codex_fixture.record

SUCCESS = (Path(__file__).parent / "fixtures/claude_print_success.jsonl").read_bytes()
RECORDS = [json.loads(line) for line in SUCCESS.splitlines()]


class ClaudeAdapterTests(unittest.TestCase):
    def setUp(self) -> None:
        # Reuse only attempt/session construction, not Codex parser tests.
        fixture = codex_fixture.CodexAdapterTests()
        fixture.setUp()
        self.addCleanup(fixture.doCleanups)
        self.request = replace(
            fixture.request,
            profile=replace(
                fixture.request.profile,
                name="arbitrary-profile-label",
                adapter_kind="claude",
                tested_versions=(TESTED_VERSION,),
                capabilities=OBSERVED_CAPABILITIES,
                container=ContainerSettings(
                    "sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53",
                    fixture.root / "engine.sock",
                    "/usr/local/bin/claude",
                    "fixture-login",
                    credential_layout=CredentialLayout.CLAUDE,
                ),
            ),
            client_version=TESTED_VERSION,
        )
        self.patchers = [
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
        ]
        for patcher in self.patchers:
            patcher.start()
            self.addCleanup(patcher.stop)

    def prepared(self) -> ClaudeAdapter:
        adapter = create_adapter(self.request.profile, TaskRequirements(needs_write=True))
        self.assertIsInstance(adapter, ClaudeAdapter)
        assert isinstance(adapter, ClaudeAdapter)
        invocation = adapter.prepare(self.request)
        self.assertIn("stream-json", invocation.arguments)
        self.assertNotIn("-o", invocation.arguments)
        return adapter

    def feed(
        self, adapter: ClaudeAdapter, data: bytes, *, eof: bool = False
    ) -> tuple[Observation, ...]:
        observations = adapter.feed(data, observed_at=NOW, eof=eof)
        validate_adapter_observations(self.request, observations)
        return observations

    def test_every_split_and_bytewise_unicode_replay(self) -> None:
        for split in range(len(SUCCESS) + 1):
            adapter = self.prepared()
            observations = self.feed(adapter, SUCCESS[:split])
            self.assertNotEqual(adapter.completion, CompletionState.CONFIRMED)
            observations += self.feed(adapter, SUCCESS[split:], eof=True)
            self.assertEqual(adapter.completion, CompletionState.CONFIRMED)
            self.assertEqual(adapter.submission, SubmissionState.SUBMITTED)
            self.assertFalse(any(isinstance(o.payload, InputRequested) for o in observations))
        adapter = self.prepared()
        for byte in SUCCESS:
            self.feed(adapter, bytes([byte]))
        self.feed(adapter, b"", eof=True)
        self.assertEqual(adapter.usage.cached_input_tokens, 4152)
        self.assertEqual(adapter.usage.cache_write_input_tokens, 1961)
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)

    def test_ansi_redraw_diagnostics_and_final_record_without_newline(self) -> None:
        adapter = self.prepared()
        data = b"\x1b[2Kdiagnostic\r\n" + b"\x1b[32m" + SUCCESS.rstrip(b"\n") + b"\x1b[0m"
        for byte in data:
            self.feed(adapter, bytes([byte]))
        self.feed(adapter, b"", eof=True)
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)

    def test_thinking_progress_is_control_only_and_follows_init(self) -> None:
        session = RECORDS[1]["session_id"]
        progress: dict[str, object] = {
            "type": "system",
            "subtype": "thinking_tokens",
            "estimated_tokens": 50,
            "estimated_tokens_delta": 50,
            "session_id": session,
            "uuid": "progress",
        }
        head = record(RECORDS[0]) + record(RECORDS[1])
        rest = b"".join(record(r) for r in RECORDS[2:])

        adapter = self.prepared()
        self.feed(adapter, head)
        self.assertEqual(self.feed(adapter, record(progress)), ())
        self.assertNotEqual(adapter.submission, SubmissionState.SUBMITTED)
        self.feed(adapter, rest, eof=True)
        self.assertEqual(adapter.completion, CompletionState.CONFIRMED)

        for data in (
            record(RECORDS[0]) + record(progress) + record(RECORDS[1]) + rest,
            head + record({**progress, "estimated_tokens": True}) + rest,
            head + record({**progress, "estimated_tokens_delta": -1}) + rest,
        ):
            adapter = self.prepared()
            self.feed(adapter, data, eof=True)
            self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)

    def test_faults_are_bounded_and_never_confirm_completion(self) -> None:
        cases = [
            b"",
            SUCCESS[:-30],
            SUCCESS + record(RECORDS[-1]),
            b'{"type":"system","type":"result"}\n',
            b"[]\n",
            b"\xff\n",
            b"x" * (MAX_LINE_BYTES + 1),
            b"\x1b[2KApproval required?\r\n" + record(RECORDS[1]),
            record(RECORDS[1]) + record(RECORDS[-1]),
            SUCCESS.replace(b'"success"', b'"error_during_execution"'),
            SUCCESS.replace(b'"permission_denials": []', b'"permission_denials": [{}]'),
            SUCCESS.replace(b'"is_error": false', b'"is_error": true'),
            SUCCESS.replace(b'"input_tokens": 4', b'"input_tokens": true'),
            SUCCESS.replace(b'"name": "Write"', b'"name": "Bash"'),
            SUCCESS.replace(b'"type": "rate_limit_event"', b'"type": "unknown"'),
            SUCCESS.replace(b'"type": "user"', b'"type": "assistant"'),
            record(RECORDS[1]) + b"diagnostic\n" * MAX_RECORDS,
        ]
        mutations: tuple[dict[str, object], ...] = (
            {"type": []},
            {"uuid": None},
            {"session_id": []},
            {"api_error_status": 500},
            {"safety_stops": True},
            {"stop_reason": "max_tokens"},
            {"usage": {"output_tokens_details": []}},
        )
        for mutation in mutations:
            rows = [dict(r) for r in RECORDS]
            rows[-1].update(mutation)
            cases.append(b"".join(record(r) for r in rows))
        cases.append(SUCCESS + b"42\n")
        changed = [dict(r) for r in RECORDS]
        changed[-1]["session_id"] = "another-session"
        cases.append(b"".join(record(r) for r in changed))
        for data in cases:
            with self.subTest(data=data[:80]):
                adapter = self.prepared()
                observations = self.feed(adapter, data, eof=True)
                self.assertEqual(adapter.completion, CompletionState.AMBIGUOUS)
                self.assertLessEqual(
                    sum(isinstance(o.payload, ClientFailureObserved) for o in observations), 1
                )
                self.assertLessEqual(len(adapter._buffer), MAX_LINE_BYTES)
                self.assertFalse(
                    any(
                        isinstance(o.payload, CompletionObserved)
                        and o.payload.state is CompletionState.CONFIRMED
                        for o in observations
                    )
                )

    def test_fresh_state_eof_and_unsupported_input(self) -> None:
        first, second = self.prepared(), self.prepared()
        self.feed(first, SUCCESS, eof=True)
        self.assertEqual(second.submission, SubmissionState.NOT_SUBMITTED)
        self.assertEqual(self.feed(first, b"", eof=True), ())
        with self.assertRaises(ValueError):
            self.feed(first, b"late")
        with self.assertRaises(ValueError):
            first.prepare(self.request)
        with self.assertRaises(UnsupportedCapability):
            first.encode_input(None)  # type: ignore[arg-type]

    def test_registry_does_not_infer_from_profile_name_or_executable(self) -> None:
        profile = replace(self.request.profile, adapter_kind="codex", name="claude")
        with self.assertRaises(ValueError):
            validate_profile(profile, TaskRequirements(needs_write=True))
        for requirements in (
            TaskRequirements(live_input=True),
            TaskRequirements(deny_network=True),
        ):
            with self.assertRaises(ValueError):
                create_adapter(self.request.profile, requirements)
        with self.assertRaises(ValueError):
            replace(self.request.profile, adapter_kind="unknown")
