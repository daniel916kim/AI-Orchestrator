"""Separate Linux-container Codex policy. macOS observations never enable Linux.

Reviewed image IDs/version pairs belong here only after real compatibility probes.
The containment backend is usable by controlled fixtures independently of whether
an AI client's protocol/authentication has been validated for a particular image.
"""

from pathlib import Path

from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.events import EventScope
from ai_orchestrator.domain.models import (
    ApprovalPolicy,
    ClientProfile,
    CredentialLayout,
    SandboxMode,
    Support,
    TerminalSize,
)
from ai_orchestrator.execution import ExecutionRequest

from .base import Invocation
from .codex import CodexAdapter
from .codex_profile import FINAL_MESSAGE_FILENAME, MAX_PROMPT_BYTES, CodexRequirements

# Exact package/image binding reviewed against the authenticated 2026-12-20
# compatibility probe and controlled sandbox/containment checks. See
# docs/PROCESS_CONTAINMENT.md. This does not promote native macOS cleanup.
LINUX_TESTED_VERSION = "codex-cli 0.179.0-alpha.5.1"
VERIFIED_LINUX_IMAGES: dict[str, str] = {
    "sha256:7f96df7a00fe7258f919fe345cf880fc52160271ebf0d8c69e9923b56482184f": LINUX_TESTED_VERSION,
}


def validate_linux_candidate(profile: ClientProfile, requirements: CodexRequirements) -> None:
    """Validate manual probe policy without declaring compatibility established."""
    settings = profile.container
    if settings is None or len(profile.tested_versions) != 1:
        raise ConfigurationError("Linux candidate requires one pinned image and exact version")
    if settings.credential_layout is not CredentialLayout.CODEX:
        raise ConfigurationError("Linux Codex requires its own credential layout")
    if not settings.nested_sandbox:
        raise ConfigurationError("Linux Codex requires the reviewed nested-sandbox syscall profile")
    if (settings.client_executable, settings.python_executable) != (
        "/usr/local/bin/codex",
        "/usr/local/bin/python3",
    ):
        raise ConfigurationError("guest executable paths differ from the reviewed Linux image")
    if (
        profile.arguments
        or profile.approval_policy is not ApprovalPolicy.ON_REQUEST
        or profile.sandbox is not SandboxMode.WORKSPACE_WRITE
    ):
        raise ConfigurationError("Linux Codex requires the fixed writable on-request exec profile")
    if (
        requirements.live_input
        or requirements.resume
        or requirements.repository_only_reads
        or requirements.deny_network
    ):
        raise ConfigurationError("requested Linux client capability/policy is unverified")
    if any(
        getattr(profile.capabilities, name) is Support.SUPPORTED
        for name in ("live_input", "resume", "forced_cleanup")
    ):
        raise ConfigurationError("client configuration cannot assert runtime containment support")


def validate_linux_profile(profile: ClientProfile, requirements: CodexRequirements) -> None:
    validate_linux_candidate(profile, requirements)
    assert profile.container is not None
    version = VERIFIED_LINUX_IMAGES.get(profile.container.image)
    if version is None or profile.tested_versions != (version,):
        raise ConfigurationError(
            "Linux Codex image/version requires separate compatibility evidence"
        )


def candidate_invocation(
    profile: ClientProfile,
    requirements: CodexRequirements,
    prompt: str,
    workspace: Path,
    size: TerminalSize | None = None,
) -> Invocation:
    """Build fixed probe framing. This does not authorize production submission."""
    validate_linux_candidate(profile, requirements)
    size = size or TerminalSize()
    if size != TerminalSize():
        raise ConfigurationError("Linux Codex requires the reviewed terminal dimensions")
    final_message = workspace / FINAL_MESSAGE_FILENAME
    if final_message.exists() or final_message.is_symlink():
        raise ConfigurationError("Linux Codex final-message path must be new")
    if prompt.startswith("-") or len(prompt.encode()) > MAX_PROMPT_BYTES:
        raise ConfigurationError("Linux Codex prompt exceeds validated framing")
    assert profile.container is not None
    return Invocation(
        Path(profile.container.client_executable),
        (
            "-a",
            "on-request",
            "exec",
            "--ignore-user-config",
            "--ephemeral",
            "--no-subagents",
            "--skip-git-repo-check",
            "--sandbox",
            "workspace-write",
            "--json",
            "--color",
            "never",
            "-o",
            f"/workspace/{FINAL_MESSAGE_FILENAME}",
            prompt,
        ),
        workspace,
        size,
        environment=(("TERM", "dumb"),),
    )


class LinuxCodexAdapter(CodexAdapter):
    def prepare(self, request: ExecutionRequest) -> Invocation:
        if self._scope is not None or request.continuation_id is not None:
            raise ConfigurationError("Linux Codex requires a fresh one-shot adapter")
        validate_linux_profile(request.profile, self.requirements)
        invocation = candidate_invocation(
            request.profile,
            self.requirements,
            request.task.brief,
            request.workspace.path,
            request.session.size,
        )
        self._scope = EventScope.for_attempt(request.attempt.owner, request.session.id)
        return invocation
