"""Deterministic, evidence-bound routing, independent of session capacity."""

from collections.abc import Callable
from dataclasses import asdict, dataclass

from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain.models import Capability, ClientProfile, Support

from .registry import registration, validate_profile
from .registry import verify_native_version as verify_version
from .requirements import TaskRequirements


def verified_capabilities(profile: ClientProfile) -> dict[str, object]:
    """Call only after registry validation of the exact profile/image/version.

    Configuration may disable a protocol capability but cannot establish support.
    Containment evidence belongs to the registered execution boundary separately.
    """
    protocol = registration(profile).protocol_capabilities
    effective = {
        capability.value: (
            getattr(protocol, capability.value).value
            if getattr(profile.capabilities, capability.value) is Support.SUPPORTED
            else getattr(profile.capabilities, capability.value).value
        )
        for capability in Capability
    }
    # Forced cleanup is never a property of a stream protocol.
    effective["forced_cleanup"] = Support.UNKNOWN.value
    return {
        "protocol": effective,
        "containment": {
            "boundary": "container" if profile.container else "native",
            "forced_cleanup": "supported" if profile.container else "unknown",
            "image": profile.container.image if profile.container else None,
        },
    }


@dataclass(frozen=True, slots=True)
class Selection:
    profile: ClientProfile
    requirements: TaskRequirements
    eligible: tuple[str, ...]
    candidates: tuple[str, ...]
    reason: str

    def to_mapping(self) -> dict[str, object]:
        return {
            "requirements": asdict(self.requirements),
            "candidate_order": list(self.candidates),
            "eligible_candidates": list(self.eligible),
            "selected_profile": self.profile.name,
            "profile_id": str(self.profile.id),
            "adapter_kind": self.profile.adapter_kind,
            "tested_version": self.profile.tested_versions[0],
            "reason": self.reason,
            "declared_capabilities": {
                name: value.value for name, value in asdict(self.profile.capabilities).items()
            },
            "verified_capabilities": verified_capabilities(self.profile),
        }


def select_profile(
    config: AppConfig,
    pinned: str,
    candidates: tuple[str, ...],
    requirements: TaskRequirements,
    *,
    verify_native: bool = False,
    validator: Callable[[ClientProfile, TaskRequirements], None] = validate_profile,
) -> Selection:
    order = (pinned,) if pinned else candidates or tuple(client.name for client in config.clients)
    if not order:
        raise ConfigurationError("no configured candidates for capability selection")
    # Misspelled names are invalid policy, even if an earlier candidate is eligible.
    configured = {client.name for client in config.clients}
    if any(name not in configured for name in (*order, *candidates)):
        raise ConfigurationError("candidate profile is not configured")
    eligible: list[ClientProfile] = []
    for name in order:
        try:
            profile = config.select_client(name, needs_write=requirements.needs_write)
            validator(profile, requirements)
            if requirements.usage:
                profile.capabilities.require(Capability.USAGE)
            if verify_native and profile.container is None:
                verify_version(profile)
        except (ValueError, OSError):
            if pinned:
                raise
            continue
        eligible.append(profile)
    if not eligible:
        raise ConfigurationError("no eligible client satisfies the requested execution guarantees")
    return Selection(
        eligible[0],
        requirements,
        tuple(profile.name for profile in eligible),
        order,
        "explicit_profile" if pinned else "first_eligible_in_configured_order",
    )
