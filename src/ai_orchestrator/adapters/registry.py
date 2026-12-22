"""Bounded protocol selection; profile labels and executable names never select clients."""

from collections.abc import Callable
from dataclasses import dataclass
from types import MappingProxyType

from ai_orchestrator.config import ConfigurationError
from ai_orchestrator.domain.models import ClientProfile

from .base import ClientAdapter
from .claude import ClaudeAdapter
from .claude_profile import validate_profile as validate_claude
from .codex import CodexAdapter
from .codex_linux import LinuxCodexAdapter, validate_linux_profile
from .codex_profile import FINAL_MESSAGE_FILENAME
from .codex_profile import validate_profile as validate_codex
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


REGISTRY = MappingProxyType(
    {
        "codex": AdapterRegistration(_validate_codex, _codex, FINAL_MESSAGE_FILENAME),
        "claude": AdapterRegistration(validate_claude, lambda p, r: ClaudeAdapter(r), None),
    }
)


def registration(profile: ClientProfile) -> AdapterRegistration:
    try:
        return REGISTRY[profile.adapter_kind]
    except KeyError:
        raise ConfigurationError("unregistered adapter kind") from None


def validate_profile(profile: ClientProfile, requirements: TaskRequirements) -> None:
    registration(profile).validate(profile, requirements)


def create_adapter(profile: ClientProfile, requirements: TaskRequirements) -> ClientAdapter:
    entry = registration(profile)
    entry.validate(profile, requirements)
    return entry.construct(profile, requirements)
