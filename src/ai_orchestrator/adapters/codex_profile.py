"""Evidence-bound preflight for the Phase 1 Codex exec profile.

This is not the streaming adapter. Production invocation must use this gate,
not rely on capability/version declarations supplied by configuration alone.
"""

import platform
import subprocess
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
    SandboxMode,
    Support,
    TerminalSize,
)

TESTED_VERSION = "codex-cli 0.179.0-alpha.5.1"
MAX_PROMPT_BYTES = 32 * 1024
FINAL_MESSAGE_FILENAME = ".ai-orchestrator-final.txt"
OBSERVED_CAPABILITIES = Capabilities(
    completion=Support.SUPPORTED,
    live_input=Support.UNSUPPORTED,
    resume=Support.UNSUPPORTED,
    usage=Support.SUPPORTED,
    forced_cleanup=Support.UNKNOWN,
)


@dataclass(frozen=True, slots=True)
class CodexRequirements:
    """Requested guarantees; tool execution requires cleanup unless explicitly bounded.

    Disabling forced_cleanup does not establish cleanup support or permission to
    run arbitrary tools. It is reserved for explicitly bounded configurations.
    """

    needs_write: bool = False
    live_input: bool = False
    resume: bool = False
    forced_cleanup: bool = True
    repository_only_reads: bool = False
    deny_network: bool = False

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            v.boolean(getattr(self, name), name)


def validate_profile(profile: ClientProfile, requirements: CodexRequirements) -> None:
    """Fail before any subprocess for unsupported policy/capability declarations."""
    if not isinstance(profile, ClientProfile) or not isinstance(requirements, CodexRequirements):
        raise ConfigurationError("Codex preflight requires a profile and execution requirements")
    if profile.tested_versions != (TESTED_VERSION,):
        raise ConfigurationError("Codex profile must name only the evidence-backed tested build")
    if profile.arguments:
        # No extra flags have been validated. An empty allowlist also prevents
        # aliases, positional subcommands and -c overrides from changing policy.
        raise ConfigurationError("extra Codex arguments are not supported by the tested profile")
    if profile.approval_policy is not ApprovalPolicy.ON_REQUEST:
        raise ConfigurationError("Codex exec requires the tested on-request approval policy")
    if requirements.needs_write and profile.sandbox is not SandboxMode.WORKSPACE_WRITE:
        raise ConfigurationError("editing requires the workspace-write profile")
    if requirements.repository_only_reads or requirements.deny_network:
        raise ConfigurationError(
            "required filesystem/network restrictions lack enforcement evidence"
        )
    for capability in Capability:
        declared = getattr(profile.capabilities, capability.value)
        observed = getattr(OBSERVED_CAPABILITIES, capability.value)
        if declared is Support.SUPPORTED and observed is not Support.SUPPORTED:
            raise ConfigurationError("configured Codex capability exceeds recorded evidence")
    required = [Capability.COMPLETION]
    for enabled, capability in (
        (requirements.live_input, Capability.LIVE_INPUT),
        (requirements.resume, Capability.RESUME),
        (requirements.forced_cleanup, Capability.FORCED_CLEANUP),
    ):
        if enabled:
            required.append(capability)
    OBSERVED_CAPABILITIES.require(*required)
    profile.capabilities.require(*required)


def verify_version(profile: ClientProfile) -> str:
    """Inspect only --version, with a deadline; never include client output in errors."""
    try:
        result = subprocess.run(
            [str(profile.executable), "--version"],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=10,
            check=True,
        )
        if len(result.stdout) > 4096:
            raise ConfigurationError("Codex version output exceeds the supported size")
        version = result.stdout.decode("utf-8").strip()
    except (OSError, subprocess.SubprocessError, UnicodeError):
        raise ConfigurationError(
            "could not verify the configured Codex executable version"
        ) from None
    if version != TESTED_VERSION:
        raise ConfigurationError("installed Codex build has no recorded compatibility evidence")
    profile.require_version(version)
    return version


def prepare_invocation(
    profile: ClientProfile,
    *,
    requirements: CodexRequirements = CodexRequirements(),
    prompt: str,
    cwd: Path,
    final_message: Path,
) -> Invocation:
    """Preflight and build the tested launch, without submitting an AI task.

    The backend must call this immediately before launch. A version string on an
    ExecutionRequest is not a substitute for inspecting the actual executable.
    """
    validate_profile(profile, requirements)
    # Keep support within the observed host configuration until new probes exist.
    if (
        platform.system() != "Darwin"
        or platform.machine() != "arm64"
        or platform.mac_ver()[0] != "26.3"
    ):
        raise ConfigurationError("Codex exec host configuration needs compatibility validation")
    v.text(prompt, "prompt")
    if prompt.startswith("-"):
        # Preserve the tested argument framing without allowing a prompt to be
        # interpreted as a client flag. A -- separator needs its own probe.
        raise ConfigurationError("task prompt cannot begin with a command-line option prefix")
    if len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
        raise ConfigurationError("task prompt exceeds the bounded argument framing limit")
    if not cwd.is_absolute() or not cwd.is_dir():
        raise ConfigurationError("Codex working directory must be an existing absolute directory")
    if not final_message.is_absolute() or final_message.resolve().parent != cwd.resolve():
        raise ConfigurationError("final message must be directly inside the owned workspace")
    if final_message.exists() or final_message.is_symlink():
        raise ConfigurationError("final-message path must be new")
    verify_version(profile)
    return Invocation(
        profile.executable,
        (
            "-a",
            "on-request",
            "exec",
            "--ignore-user-config",
            "--ephemeral",
            "--no-subagents",
            "--sandbox",
            profile.sandbox.value,
            "--json",
            "--color",
            "never",
            "-o",
            str(final_message),
            prompt,
        ),
        cwd,
        TerminalSize(24, 80),
        requires_process_exit=True,
        environment=(("TERM", "dumb"),),
    )
