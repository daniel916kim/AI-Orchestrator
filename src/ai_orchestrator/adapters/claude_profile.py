"""Evidence-bound Claude print policy with an independent Linux image registry.

Native arbitrary-tool cleanup is unsupported. Candidate invocations are for
explicit opt-in probes; production preparation additionally requires registered
image/version evidence and an owned runtime version check before launch.
"""

import os
import platform
import stat
from dataclasses import dataclass
from pathlib import Path

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import (
    ApprovalPolicy,
    Capabilities,
    Capability,
    ClientProfile,
    CredentialLayout,
    SandboxMode,
    Support,
    TerminalSize,
)
from ai_orchestrator.transport.container import ContainerScope

TESTED_VERSION = "2.1.319 (Claude Code)"
MAX_PROMPT_BYTES = 32 * 1024
FILE_TOOLS = "Read,Write,Edit"
OBSERVED_CAPABILITIES = Capabilities(
    completion=Support.SUPPORTED,
    live_input=Support.UNSUPPORTED,
    resume=Support.UNSUPPORTED,
    usage=Support.SUPPORTED,
    forced_cleanup=Support.UNKNOWN,  # Supplied independently by the execution boundary.
)
# Retained Linux permission and real cleanup acceptance, 2026-12-22.
# See docs/CLAUDE_COMPATIBILITY.md. This does not register native execution.
VERIFIED_LINUX_IMAGES: dict[str, str] = {
    "sha256:5de777b78d8de0635821bd838fdb5163a5b737ec8423a99f0030de5ea94e3c53": TESTED_VERSION,
}


@dataclass(frozen=True, slots=True)
class ClaudeRequirements:
    """Matches Codex's vocabulary until step 3 introduces shared requirements."""

    needs_write: bool = False
    live_input: bool = False
    resume: bool = False
    forced_cleanup: bool = True
    repository_only_reads: bool = False
    deny_network: bool = False

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            v.boolean(getattr(self, name), name)


def validate_candidate(profile: ClientProfile, requirements: ClaudeRequirements) -> None:
    """Check opt-in probe policy without asserting runtime compatibility."""
    if not isinstance(profile, ClientProfile) or not isinstance(requirements, ClaudeRequirements):
        raise ConfigurationError("Claude preflight requires a profile and execution requirements")
    if profile.container is None:
        raise ConfigurationError(
            "native Claude tool cleanup is unsupported; a verified scope is required"
        )
    if profile.arguments:
        raise ConfigurationError(
            "extra Claude arguments are unsupported by the fixed print profile"
        )
    if profile.tested_versions != (TESTED_VERSION,):
        raise ConfigurationError(
            "Claude candidate requires its exact separately tested Linux version"
        )
    if profile.approval_policy is not ApprovalPolicy.ON_REQUEST:
        raise ConfigurationError("Claude requires the tested on-request approval policy")
    if profile.sandbox is not SandboxMode.WORKSPACE_WRITE:
        raise ConfigurationError("Claude has only a writable file-tool candidate policy")
    if requirements.live_input or requirements.resume:
        raise ConfigurationError("Claude print live input and resume are unsupported")
    if requirements.repository_only_reads or requirements.deny_network:
        raise ConfigurationError(
            "requested Claude filesystem/network restrictions lack enforcement evidence"
        )
    settings = profile.container
    if settings.credential_layout is not CredentialLayout.CLAUDE or not settings.credential_volume:
        raise ConfigurationError(
            "Claude requires its own explicit client-managed credential volume"
        )
    if settings.nested_sandbox:
        raise ConfigurationError("Claude cannot use the Codex nested-sandbox syscall expansion")
    if (settings.client_executable, settings.python_executable) != (
        "/usr/local/bin/claude",
        "/usr/local/bin/python3",
    ):
        raise ConfigurationError("Claude guest paths differ from the reviewed image layout")
    for capability in Capability:
        if (
            getattr(profile.capabilities, capability.value) is Support.SUPPORTED
            and getattr(OBSERVED_CAPABILITIES, capability.value) is not Support.SUPPORTED
        ):
            raise ConfigurationError(
                "configured Claude capability exceeds recorded client evidence"
            )
    profile.capabilities.require(Capability.COMPLETION)


def validate_profile(profile: ClientProfile, requirements: ClaudeRequirements) -> None:
    validate_candidate(profile, requirements)
    assert profile.container is not None
    if VERIFIED_LINUX_IMAGES.get(profile.container.image) != profile.tested_versions[0]:
        raise ConfigurationError(
            "Claude Linux image/version has no registered compatibility evidence"
        )
    if (platform.system(), platform.machine(), platform.mac_ver()[0]) != (
        "Darwin",
        "arm64",
        "26.3",
    ):
        raise ConfigurationError("Claude container host requires separate compatibility evidence")


def candidate_invocation(
    profile: ClientProfile,
    requirements: ClaudeRequirements,
    prompt: str,
    workspace: Path,
    size: TerminalSize | None = None,
) -> Invocation:
    """Build fixed file-only probe framing, not production launch authorization."""
    validate_candidate(profile, requirements)
    size = size or TerminalSize()
    if size != TerminalSize(24, 80):
        raise ConfigurationError("Claude requires the tested terminal dimensions")
    try:
        v.text(prompt, "prompt")
        if len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
            raise ValueError()
    except (ValueError, UnicodeError):
        raise ConfigurationError("Claude prompt must be bounded nonempty UTF-8 text") from None
    try:
        if (
            not isinstance(workspace, Path)
            or not workspace.is_absolute()
            or not stat.S_ISDIR(workspace.lstat().st_mode)
        ):
            raise ValueError()
        if not stat.S_ISREG(profile.executable.lstat().st_mode) or not os.access(
            profile.executable, os.X_OK
        ):
            raise ValueError()
    except (OSError, ValueError):
        raise ConfigurationError(
            "Claude requires a resolved engine and existing workspace"
        ) from None
    assert profile.container is not None
    return Invocation(
        Path(profile.container.client_executable),
        (
            "--safe-mode",
            "--restricted",
            "--strict-mcp-config",
            "--mcp-config",
            '{"mcpServers":{}}',
            "--setting-sources",
            "",
            "--disable-slash-commands",
            "--no-chrome",
            "--print",
            "--verbose",
            "--output-format",
            "stream-json",
            "--no-session-persistence",
            "--max-budget-usd",
            "1",
            "--tools",
            FILE_TOOLS,
            "--allowedTools",
            FILE_TOOLS,
            "--permission-mode",
            "manual",
            "--permission-prompts",
            "none",
            "--",
            prompt,
        ),
        workspace,
        size,
        requires_process_exit=True,
        environment=(("TERM", "dumb"),),
    )


def prepare_invocation(
    profile: ClientProfile,
    *,
    requirements: ClaudeRequirements = ClaudeRequirements(),
    prompt: str,
    cwd: Path,
    size: TerminalSize | None = None,
) -> Invocation:
    validate_profile(profile, requirements)
    return candidate_invocation(profile, requirements, prompt, cwd, size)


def verify_runtime(profile: ClientProfile, scope: ContainerScope, workspace: Path) -> None:
    """Verify the registered guest in an owned version scope immediately before launch.

    The caller must retain/close scope on failure. The shared execution backend
    already performs this version probe for every container execution.
    """
    validate_profile(profile, ClaudeRequirements())
    if scope.settings != profile.container or scope.executable != profile.executable:
        raise ConfigurationError("Claude runtime verification requires its exact owned boundary")
    scope.verify_version(TESTED_VERSION, workspace)
