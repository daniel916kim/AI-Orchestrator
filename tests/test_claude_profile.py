"""Claude evidence gates; synthetic image records never certify real compatibility."""

import io
import sys
import tempfile
from contextlib import redirect_stderr
from dataclasses import replace
from pathlib import Path
from unittest import TestCase
from unittest.mock import Mock, patch
from uuid import uuid4

from ai_orchestrator.adapters.claude_profile import (
    OBSERVED_CAPABILITIES,
    TESTED_VERSION,
    ClaudeRequirements,
    candidate_invocation,
    prepare_invocation,
    validate_profile,
    verify_runtime,
)
from ai_orchestrator.adapters.codex_linux import VERIFIED_LINUX_IMAGES as CODEX_IMAGES
from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.models import (
    ApprovalPolicy,
    Capability,
    ClientProfile,
    ContainerSettings,
    CredentialLayout,
    SandboxMode,
    Support,
    TerminalSize,
)
from ai_orchestrator.transport.container import ContainerError
from scripts.probe_container_claude import driver_source, main, tool_source

IMAGE = "sha256:" + "c" * 64


class ClaudeProfileTests(TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.profile = ClientProfile(
            uuid4(),
            "user-selected-name",
            Path(sys.executable).resolve(),
            (TESTED_VERSION,),
            OBSERVED_CAPABILITIES,
            SandboxMode.WORKSPACE_WRITE,
            container=ContainerSettings(
                IMAGE,
                self.root / "engine.sock",
                "/usr/local/bin/claude",
                "dedicated-login",
                credential_layout=CredentialLayout.CLAUDE,
            ),
        )
        self.requirements = ClaudeRequirements(needs_write=True)

    def reject(
        self,
        profile: ClientProfile,
        requirements: ClaudeRequirements | None = None,
        *,
        registered: bool = True,
    ) -> None:
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch(
                "ai_orchestrator.adapters.claude_profile.VERIFIED_LINUX_IMAGES",
                {IMAGE: TESTED_VERSION} if registered else {},
            ),
            patch("subprocess.run") as run,
            patch("subprocess.Popen") as popen,
            patch("ai_orchestrator.transport.container.ContainerScope") as scope,
        ):
            with self.assertRaises(ValueError) as error:
                prepare_invocation(
                    profile,
                    requirements=requirements or self.requirements,
                    prompt="file task",
                    cwd=self.root,
                )
        self.assertNotIn("secret-value", str(error.exception))
        run.assert_not_called()
        popen.assert_not_called()
        scope.assert_not_called()

    def test_native_unknown_image_and_codex_image_fail_before_any_spawn(self) -> None:
        self.reject(replace(self.profile, container=None))
        self.reject(replace(self.profile, container=None), ClaudeRequirements(forced_cleanup=False))
        self.reject(self.profile, registered=False)
        assert self.profile.container is not None
        for image in CODEX_IMAGES:
            self.reject(
                replace(self.profile, container=replace(self.profile.container, image=image))
            )
        for versions in (("unknown",), (TESTED_VERSION, "unknown")):
            self.reject(replace(self.profile, tested_versions=versions))

    def test_fixed_tool_policy_and_runtime_gate_with_synthetic_registry(self) -> None:
        with (
            patch("platform.system", return_value="Darwin"),
            patch("platform.machine", return_value="arm64"),
            patch("platform.mac_ver", return_value=("26.3", (), "")),
            patch(
                "ai_orchestrator.adapters.claude_profile.VERIFIED_LINUX_IMAGES",
                {IMAGE: TESTED_VERSION},
            ),
        ):
            invocation = prepare_invocation(
                self.profile,
                requirements=self.requirements,
                prompt="--literal option\ncafé",
                cwd=self.root,
            )
            self.assertEqual(invocation.executable, Path("/usr/local/bin/claude"))
            self.assertEqual(invocation.arguments[-2:], ("--", "--literal option\ncafé"))
            self.assertIn("Read,Write,Edit", invocation.arguments)
            self.assertNotIn("Bash", invocation.arguments)
            self.assertNotIn("--dangerously-skip-permissions", invocation.arguments)
            scope = Mock(settings=self.profile.container, executable=self.profile.executable)
            scope.verify_version.side_effect = ContainerError("changed runtime")
            with self.assertRaises(ContainerError):
                verify_runtime(self.profile, scope, self.root)
            scope.verify_version.assert_called_once_with(TESTED_VERSION, self.root)
            with self.assertRaises(ConfigurationError):
                verify_runtime(self.profile, Mock(settings=None), self.root)

    def test_policy_overrides_delegation_and_protocol_changes_are_rejected(self) -> None:
        for args in (
            ("--dangerously-skip-permissions",),
            ("--permission-mode", "auto"),
            ("--settings", "secret-value"),
            ("--tools", "Bash,Agent"),
            ("--add-dir", "/"),
            ("--agents", "secret-value"),
            ("--plugin-dir", "secret-value"),
            ("--input-format", "stream-json"),
            ("--resume", "secret-value"),
            ("--",),
            ("auth",),
        ):
            with self.subTest(args=args):
                self.reject(replace(self.profile, arguments=args))
        self.reject(replace(self.profile, approval_policy=ApprovalPolicy.NEVER))
        self.reject(replace(self.profile, sandbox=SandboxMode.READ_ONLY))
        for name in ("live_input", "resume", "deny_network", "repository_only_reads"):
            self.reject(self.profile, replace(self.requirements, **{name: True}))
        for capability in (Capability.LIVE_INPUT, Capability.RESUME, Capability.FORCED_CLEANUP):
            capabilities = replace(OBSERVED_CAPABILITIES, **{capability.value: Support.SUPPORTED})
            self.reject(replace(self.profile, capabilities=capabilities))
        self.reject(
            replace(
                self.profile,
                capabilities=replace(OBSERVED_CAPABILITIES, completion=Support.UNKNOWN),
            )
        )

    def test_credential_and_guest_layouts_cannot_be_substituted(self) -> None:
        assert self.profile.container is not None
        for changes in (
            {"credential_layout": CredentialLayout.CODEX},
            {"credential_volume": None},
            {"client_executable": "/other/claude"},
            {"python_executable": "/other/python"},
            {"nested_sandbox": True},
        ):
            self.reject(replace(self.profile, container=replace(self.profile.container, **changes)))

    def test_prompt_workspace_terminal_and_engine_validation(self) -> None:
        for prompt in ("", "bad\x00", "\ud800", "é" * 17000):
            with self.assertRaises(ConfigurationError):
                candidate_invocation(self.profile, self.requirements, prompt, self.root)
        for cwd in (Path("relative"), self.root / "absent", self.profile.executable):
            with self.assertRaises(ConfigurationError):
                candidate_invocation(self.profile, self.requirements, "prompt", cwd)
        link = self.root / "link"
        link.symlink_to(self.root, target_is_directory=True)
        with self.assertRaises(ConfigurationError):
            candidate_invocation(self.profile, self.requirements, "prompt", link)
        with self.assertRaises(ConfigurationError):
            candidate_invocation(
                self.profile, self.requirements, "prompt", self.root, TerminalSize(30, 100)
            )
        self.reject(replace(self.profile, executable=self.root / "absent"))

    def test_requirements_have_no_truthy_value_escape(self) -> None:
        for name in ClaudeRequirements.__dataclass_fields__:
            with self.assertRaises(ValueError):
                ClaudeRequirements(**{name: 1})  # type: ignore[arg-type]

    def test_container_probe_opt_in_precedes_config_or_scope_allocation(self) -> None:
        output = self.root / "unused"
        with (
            patch("scripts.probe_container_claude.load_config") as load,
            redirect_stderr(io.StringIO()),
            self.assertRaises(SystemExit) as error,
        ):
            main(["--config", "absent.toml", "--output-dir", str(output)])
        self.assertEqual(error.exception.code, 2)
        load.assert_not_called()
        self.assertFalse(output.exists())

    def test_diagnostic_sources_are_bounded_and_kill_only_live_child(self) -> None:
        tool = tool_source("token")
        driver = driver_source("token")
        compile(tool, "tool.py", "exec")
        compile(driver, "driver.py", "exec")
        self.assertIn("time.monotonic() + 45", tool)
        self.assertIn("child.kill()", driver)
        self.assertIn("child.wait(timeout=3)", driver)
        self.assertNotIn("os.kill(", driver)
        self.assertIn("time.monotonic() + 100", driver)

    def test_unverified_host_is_rejected_even_for_registered_image(self) -> None:
        with (
            patch(
                "ai_orchestrator.adapters.claude_profile.VERIFIED_LINUX_IMAGES",
                {IMAGE: TESTED_VERSION},
            ),
            patch("platform.system", return_value="Linux"),
        ):
            with self.assertRaisesRegex(ConfigurationError, "host requires separate"):
                validate_profile(self.profile, self.requirements)
