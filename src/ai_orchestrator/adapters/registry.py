"""Bounded protocol selection; profile labels and executable names never select clients."""

from collections.abc import Callable
from dataclasses import dataclass
from types import MappingProxyType

from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.models import Capabilities, Capability, ClientProfile

from .base import ClientAdapter
from .claude import ClaudeAdapter
from .claude_interactive import CAPABILITIES as INTERACTIVE_PROTOCOL
from .claude_interactive import ClaudeInteractiveAdapter
from .claude_interactive import validate_profile as validate_interactive
from .claude_profile import OBSERVED_CAPABILITIES as CLAUDE_PROTOCOL
from .claude_profile import validate_profile as validate_claude
from .codex import CodexAdapter
from .codex_linux import LinuxCodexAdapter, validate_linux_profile
from .codex_profile import FINAL_MESSAGE_FILENAME
from .codex_profile import OBSERVED_CAPABILITIES as CODEX_PROTOCOL
from .codex_profile import validate_profile as validate_codex
from .codex_profile import verify_version as verify_codex_version
from .requirements import TaskRequirements


def _validate_codex(profile: ClientProfile, requirements: TaskRequirements) -> None:
    if profile.container is None:
        validate_codex(profile, requirements)
    else:
        validate_linux_profile(profile, requirements)


def _codex(profile: ClientProfile, requirements: TaskRequirements) -> ClientAdapter:
    if profile.container is not None:
        return LinuxCodexAdapter(requirements)
    return CodexAdapter(requirements)


@dataclass(frozen=True, slots=True)
class AdapterRegistration:
    validate: Callable[[ClientProfile, TaskRequirements], None]
    construct: Callable[[ClientProfile, TaskRequirements], ClientAdapter]
    final_message_filename: str | None
    protocol_capabilities: Capabilities
    verify_native_version: Callable[[ClientProfile], str] | None


REGISTRY = MappingProxyType(
    {
        "codex": AdapterRegistration(
            _validate_codex, _codex, FINAL_MESSAGE_FILENAME, CODEX_PROTOCOL, verify_codex_version
        ),
        "claude": AdapterRegistration(
            validate_claude, lambda p, r: ClaudeAdapter(r), None, CLAUDE_PROTOCOL, None
        ),
        "claude-interactive": AdapterRegistration(
            validate_interactive,
            lambda p, r: ClaudeInteractiveAdapter(r),
            None,
            INTERACTIVE_PROTOCOL,
            None,
        ),
    }
)


def registration(profile: ClientProfile) -> AdapterRegistration:
    try:
        return REGISTRY[profile.adapter_kind]
    except KeyError:
        raise ConfigurationError("unregistered adapter kind") from None


def validate_profile(profile: ClientProfile, requirements: TaskRequirements) -> None:
    entry = registration(profile)
    entry.validate(profile, requirements)
    if requirements.usage:
        entry.protocol_capabilities.require(Capability.USAGE)
        profile.capabilities.require(Capability.USAGE)


def create_adapter(profile: ClientProfile, requirements: TaskRequirements) -> ClientAdapter:
    entry = registration(profile)
    validate_profile(profile, requirements)
    return entry.construct(profile, requirements)


def verify_native_version(profile: ClientProfile) -> str:
    verifier = registration(profile).verify_native_version
    if profile.container is not None or verifier is None:
        raise ConfigurationError("profile has no registered native version verifier")
    return verifier(profile)
