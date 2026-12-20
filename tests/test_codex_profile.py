"""Evidence-bound preflight, with no real AI clients or credentials."""

import io
import json
import subprocess
import sys
import tempfile
import unittest
from contextlib import redirect_stderr
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import uuid4

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.adapters.codex_profile import (
    OBSERVED_CAPABILITIES,
    TESTED_VERSION,
    CodexRequirements,
    prepare_invocation,
    validate_profile,
    verify_version,
)
from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.models import (
    ApprovalPolicy,
    ClientProfile,
    SandboxMode,
    Support,
    UnsupportedCapability,
)
from ai_orchestrator.transport.pty import PtyConfig, PtyTransport
from scripts.probe_codex_compatibility import cancellation_tool, main, run_cancellation_probe


class CodexProfileTests(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.profile = ClientProfile(
            uuid4(),
            "codex",
            Path(sys.executable).resolve(),
            (TESTED_VERSION,),
            OBSERVED_CAPABILITIES,
            SandboxMode.WORKSPACE_WRITE,
        )
        self.bounded = CodexRequirements(forced_cleanup=False)

    def prepare(self, requirements: CodexRequirements | None = None) -> Invocation:
        return prepare_invocation(
            self.profile,
            requirements=requirements or self.bounded,
            prompt="café\nLiteral $(not-a-shell) `example`",
            cwd=self.root,
            final_message=self.root / "final.txt",
        )

    def test_default_cleanup_gate_precedes_version_subprocess(self) -> None:
        with patch("subprocess.run") as launch, self.assertRaises(UnsupportedCapability):
            self.prepare(CodexRequirements())
        launch.assert_not_called()

    def test_required_unobserved_capabilities_fail_closed(self) -> None:
        for name in ("live_input", "resume", "forced_cleanup"):
            with self.subTest(name=name), self.assertRaises(UnsupportedCapability):
                validate_profile(self.profile, replace(self.bounded, **{name: True}))
        for name in ("repository_only_reads", "deny_network"):
            with self.subTest(name=name), self.assertRaises(ConfigurationError):
                validate_profile(self.profile, replace(self.bounded, **{name: True}))

    def test_configuration_cannot_assert_evidence(self) -> None:
        profiles = [
            replace(self.profile, tested_versions=("unprobed",)),
            replace(self.profile, tested_versions=(TESTED_VERSION, "unprobed")),
            replace(self.profile, approval_policy=ApprovalPolicy.NEVER),
        ]
        for capability in ("live_input", "resume", "forced_cleanup"):
            profiles.append(
                replace(
                    self.profile,
                    capabilities=replace(OBSERVED_CAPABILITIES, **{capability: Support.SUPPORTED}),
                )
            )
        for arguments in (
            ("--sandbox=danger-full-access",),
            ("-c", "approval_policy='never'"),
            ("exec",),
            ("--",),
            ("--model", "different-model"),
        ):
            profiles.append(replace(self.profile, arguments=arguments))
        for profile in profiles:
            with self.subTest(profile=profile), self.assertRaises(ConfigurationError):
                validate_profile(profile, self.bounded)

    def test_readonly_cannot_edit_and_unknown_completion_blocks(self) -> None:
        with self.assertRaises(ConfigurationError):
            validate_profile(
                replace(self.profile, sandbox=SandboxMode.READ_ONLY),
                replace(self.bounded, needs_write=True),
            )
        with self.assertRaises(UnsupportedCapability):
            validate_profile(
                replace(
                    self.profile,
                    capabilities=replace(OBSERVED_CAPABILITIES, completion=Support.UNKNOWN),
                ),
                self.bounded,
            )

    def test_observed_invocation_is_fixed_and_checks_actual_version(self) -> None:
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch(
                "subprocess.run",
                return_value=subprocess.CompletedProcess(
                    [], 0, (TESTED_VERSION + "\n").encode(), b""
                ),
            ) as version,
        ):
            invocation = self.prepare()
        version.assert_called_once_with(
            [str(self.profile.executable), "--version"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
            check=True,
        )
        self.assertEqual(
            invocation.arguments[:-1],
            (
                "-a",
                "on-request",
                "exec",
                "--ignore-user-config",
                "--ephemeral",
                "--no-subagents",
                "--sandbox",
                "workspace-write",
                "--json",
                "--color",
                "never",
                "-o",
                str(self.root / "final.txt"),
            ),
        )
        self.assertEqual(invocation.arguments[-1], "café\nLiteral $(not-a-shell) `example`")
        self.assertEqual(invocation.environment, (("TERM", "dumb"),))
        self.assertTrue(invocation.requires_process_exit)

    def test_actual_unknown_or_unreadable_version_is_rejected_without_output_leak(self) -> None:
        for output in (b"secret different-build", b"\xff", b"x" * 4097):
            with (
                self.subTest(output_size=len(output)),
                patch(
                    "subprocess.run", return_value=subprocess.CompletedProcess([], 0, output, b"")
                ),
                self.assertRaises(ConfigurationError) as error,
            ):
                verify_version(self.profile)
            self.assertNotIn("secret", str(error.exception))
        for failure in (
            OSError(),
            subprocess.TimeoutExpired("codex", 10),
            subprocess.CalledProcessError(1, "codex"),
        ):
            with (
                patch("subprocess.run", side_effect=failure),
                self.assertRaises(ConfigurationError),
            ):
                verify_version(self.profile)

    def test_unvalidated_platform_and_invalid_outputs_launch_nothing(self) -> None:
        with (
            patch("platform.system", return_value="Linux"),
            patch("subprocess.run") as launch,
            self.assertRaises(ConfigurationError),
        ):
            self.prepare()
        launch.assert_not_called()
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch("subprocess.run") as launch,
        ):
            (self.root / "final.txt").symlink_to(self.root / "missing")
            with self.assertRaises(ConfigurationError):
                self.prepare()
        launch.assert_not_called()

    def test_environment_overrides_reach_real_pty_child(self) -> None:
        invocation = Invocation(
            Path(sys.executable).resolve(),
            ("-c", "import os; print(os.environ['TERM']); print(os.environ['PROFILE_TEST'])"),
            self.root,
            environment=(("TERM", "dumb"),),
        )
        config = PtyConfig.from_invocation(invocation, self.root / "transcript", timeout=5)
        with patch.dict("os.environ", {"TERM": "different", "PROFILE_TEST": "inherited"}):
            with PtyTransport(config) as transport:
                while transport.returncode is None:
                    transport.pump()
        output = (self.root / "transcript" / "raw.bin").read_text()
        self.assertIn("dumb\ninherited\n", output)

    def test_prompt_cannot_override_flags_or_exceed_argument_limit(self) -> None:
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch("subprocess.run") as launch,
        ):
            for prompt in ("--sandbox=danger-full-access", "é" * 17000):
                with self.subTest(prompt_size=len(prompt)), self.assertRaises(ConfigurationError):
                    prepare_invocation(
                        self.profile,
                        requirements=self.bounded,
                        prompt=prompt,
                        cwd=self.root,
                        final_message=self.root / "final.txt",
                    )
        launch.assert_not_called()

    def test_invalid_environment_is_rejected(self) -> None:
        for environment in ((("TERM", "one"), ("TERM", "two")), (("BAD=NAME", "v"),)):
            with self.subTest(environment=environment), self.assertRaises(ValueError):
                Invocation(self.profile.executable, (), self.root, environment=environment)

    def test_forced_probe_blocks_before_creating_state_or_launching(self) -> None:
        output = self.root / "evidence"
        with (
            patch("subprocess.run") as launch,
            redirect_stderr(io.StringIO()) as stderr,
            self.assertRaises(SystemExit) as error,
        ):
            main(
                [
                    "--executable",
                    str(self.profile.executable),
                    "--output-dir",
                    str(output),
                    "--case",
                    "cancellation-forced",
                ]
            )
        self.assertEqual(error.exception.code, 2)
        self.assertIn("forced cancellation is blocked", stderr.getvalue())
        self.assertFalse(output.exists())
        launch.assert_not_called()

    def test_cancellation_tool_is_valid_and_self_expiring(self) -> None:
        source = self.root / "probe_tool.py"
        source.write_text(cancellation_tool("fixture-token"))
        subprocess.run(
            [
                sys.executable,
                "-c",
                "import runpy, time; time.sleep = lambda _: None; runpy.run_path('probe_tool.py')",
            ],
            cwd=self.root,
            check=True,
            timeout=5,
        )
        identity = json.loads((self.root / "tool.json").read_text())
        self.assertEqual(identity["token"], "fixture-token")
        self.assertGreater(identity["pid"], 0)
        self.assertIn("time.sleep(15)", source.read_text())

    def test_graceful_probe_with_fake_client_does_not_enable_forced_cleanup(self) -> None:
        binary = self.root / "fake-client"
        binary.write_text(
            f"#!{sys.executable}\n"
            "import signal, subprocess, sys, time\n"
            "def interrupted(*args):\n"
            "    raise SystemExit(1)\n"
            "signal.signal(signal.SIGINT, interrupted)\n"
            "signal.signal(signal.SIGTERM, interrupted)\n"
            "child = subprocess.Popen([sys.executable, 'probe_tool.py'], start_new_session=True)\n"
            "try:\n"
            "    time.sleep(20)\n"
            "finally:\n"
            "    child.terminate()\n"
            "    child.wait(timeout=3)\n"
        )
        binary.chmod(0o700)
        result = run_cancellation_probe(binary, self.root, timeout=5)
        self.assertTrue(result["passed"], result)
        self.assertTrue(result["separate_group"])
        self.assertTrue(result["separate_session"])
        self.assertEqual(result["forced_cleanup"], "unknown")
        self.assertEqual(OBSERVED_CAPABILITIES.forced_cleanup, Support.UNKNOWN)
