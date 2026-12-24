"""Explicit TOML configuration; no implicit home-directory or credential reads."""

import os
import shutil
import tomllib
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path
from uuid import UUID

from .domain import validation as v
from .domain.models import (
    ApprovalPolicy,
    Capabilities,
    Capability,
    ClientProfile,
    ContainerSettings,
    CredentialLayout,
    RunLimits,
    SandboxMode,
    Support,
    TerminalSize,
)

DEFAULT_LIMITS = RunLimits(2, 30 * 60, 100 * 1024 * 1024)
DEFAULT_TERMINAL = TerminalSize()


class ConfigurationError(ValueError):
    """Malformed or unsupported configuration, without echoing setting values."""


@dataclass(frozen=True, slots=True)
class ClientSettings:
    """Unresolved executable settings; selecting a client resolves its path."""

    id: UUID
    name: str
    executable: str
    tested_versions: tuple[str, ...]
    capabilities: Capabilities
    sandbox: SandboxMode
    approval_policy: ApprovalPolicy = ApprovalPolicy.ON_REQUEST
    arguments: tuple[str, ...] = ()
    container: ContainerSettings | None = None
    adapter_kind: str = "codex"

    def __post_init__(self) -> None:
        if not isinstance(self.adapter_kind, str) or self.adapter_kind not in {
            "codex",
            "claude",
            "claude-interactive",
        }:
            raise ValueError("unknown adapter kind")
        if self.container is not None and not isinstance(self.container, ContainerSettings):
            raise ConfigurationError("invalid container settings")
        v.identifier(self.id, "client id")
        v.text(self.name, "client name")
        v.text(self.executable, "executable")
        v.unique_tuple(self.tested_versions, str, "tested_versions")
        if not self.tested_versions:
            raise ConfigurationError("at least one tested version is required")
        for version in self.tested_versions:
            v.text(version, "tested version")
        if not isinstance(self.capabilities, Capabilities):
            raise ConfigurationError("capabilities must be Capabilities")
        v.enum(self.sandbox, SandboxMode, "sandbox")
        v.enum(self.approval_policy, ApprovalPolicy, "approval policy")
        if not isinstance(self.arguments, tuple):
            raise ConfigurationError("arguments must be a tuple")
        for argument in self.arguments:
            v.text(argument, "argument", empty=True)

    def resolve(self, base_dir: Path, search_path: str | None = None) -> ClientProfile:
        path = Path(self.executable).expanduser()
        if path.is_absolute() or "/" in self.executable or self.executable.startswith("."):
            executable = (base_dir / path).resolve()
        else:
            found = shutil.which(self.executable, path=search_path)
            if found is None:
                raise ConfigurationError("client executable was not found on the search path")
            executable = Path(found).resolve()
        if not executable.is_file() or not os.access(executable, os.X_OK):
            raise ConfigurationError("client executable must be an executable file")
        return ClientProfile(
            self.id,
            self.name,
            executable,
            self.tested_versions,
            self.capabilities,
            self.sandbox,
            self.approval_policy,
            self.arguments,
            self.container,
            self.adapter_kind,
        )


@dataclass(frozen=True, slots=True)
class AppConfig:
    state_dir: Path
    base_dir: Path
    limits: RunLimits = DEFAULT_LIMITS
    terminal: TerminalSize = DEFAULT_TERMINAL
    clients: tuple[ClientSettings, ...] = ()

    def __post_init__(self) -> None:
        if any(
            not isinstance(p, Path) or not p.is_absolute() for p in (self.state_dir, self.base_dir)
        ):
            raise ConfigurationError("state and configuration base directories must be absolute")
        if not isinstance(self.limits, RunLimits) or not isinstance(self.terminal, TerminalSize):
            raise ConfigurationError("invalid limits or terminal size")
        v.unique_tuple(self.clients, ClientSettings, "clients")
        if len({client.name for client in self.clients}) != len(self.clients) or len(
            {client.id for client in self.clients}
        ) != len(self.clients):
            raise ConfigurationError("client names and IDs must be unique")

    def select_client(
        self,
        name: str,
        *,
        search_path: str | None = None,
        required: tuple[Capability, ...] = (Capability.COMPLETION,),
        needs_write: bool = False,
        needs_approval: bool = False,
    ) -> ClientProfile:
        v.text(name, "client name")
        v.boolean(needs_write, "needs_write")
        v.boolean(needs_approval, "needs_approval")
        v.unique_tuple(required, Capability, "required capabilities")
        client = next((candidate for candidate in self.clients if candidate.name == name), None)
        if client is None:
            raise ConfigurationError("client name is not configured")
        if needs_write and client.sandbox is not SandboxMode.WORKSPACE_WRITE:
            raise ConfigurationError("editing requires a writable permission profile")
        if needs_approval and client.approval_policy is ApprovalPolicy.NEVER:
            raise ConfigurationError("human approval conflicts with the never approval policy")
        client.capabilities.require(*required)
        if needs_approval:
            client.capabilities.require(Capability.LIVE_INPUT)
        return client.resolve(self.base_dir, search_path)

    @classmethod
    def from_mapping(cls, data: Mapping[str, object], *, base_dir: Path) -> "AppConfig":
        try:
            root = _table(data, {"state_dir", "limits", "terminal", "clients"})
            base = base_dir.absolute()
            raw_state = _string(root.get("state_dir", ".ai-orchestrator"))
            state = (base / Path(raw_state).expanduser()).absolute()
            limits = _table(root.get("limits", {}), set(DEFAULT_LIMITS.__dataclass_fields__))
            terminal = _table(root.get("terminal", {}), {"rows", "columns"})
            entries = root.get("clients", [])
            if not isinstance(entries, list):
                raise ConfigurationError("clients must be an array of tables")
            return cls(
                state,
                base,
                RunLimits(
                    _integer(limits.get("max_sessions", DEFAULT_LIMITS.max_sessions)),
                    _number(
                        limits.get(
                            "active_seconds_per_task", DEFAULT_LIMITS.active_seconds_per_task
                        )
                    ),
                    _integer(
                        limits.get(
                            "transcript_bytes_per_session",
                            DEFAULT_LIMITS.transcript_bytes_per_session,
                        )
                    ),
                ),
                TerminalSize(
                    _integer(terminal.get("rows", DEFAULT_TERMINAL.rows)),
                    _integer(terminal.get("columns", DEFAULT_TERMINAL.columns)),
                ),
                tuple(_client(entry, base) for entry in entries),
            )
        except (ValueError, TypeError, KeyError) as error:
            raise ConfigurationError(
                "invalid configuration: check keys, value types, and policies"
            ) from error


def load_config(path: Path | None = None, *, base_dir: Path | None = None) -> AppConfig:
    """Read only path when supplied; defaults do not inspect user configuration."""
    if path is None:
        return AppConfig.from_mapping({}, base_dir=base_dir or Path.cwd())
    try:
        with path.open("rb") as stream:
            data = tomllib.load(stream)
    except tomllib.TOMLDecodeError as error:
        raise ConfigurationError("configuration is not valid TOML") from error
    return AppConfig.from_mapping(data, base_dir=base_dir or path.absolute().parent)


def _table(value: object, allowed: set[str]) -> dict[str, object]:
    if not isinstance(value, Mapping) or any(key not in allowed for key in value):
        raise ConfigurationError("configuration table contains unknown settings")
    return dict(value)


def _string(value: object) -> str:
    v.text(value, "setting")
    assert isinstance(value, str)
    return value


def _integer(value: object) -> int:
    v.integer(value, "setting")
    assert isinstance(value, int)
    return value


def _number(value: object) -> float:
    v.number(value, "setting")
    assert isinstance(value, (int, float))
    return float(value)


def _strings(value: object, *, empty: bool = False) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise ConfigurationError("setting must be an array of strings")
    for item in value:
        v.text(item, "array item", empty=empty)
    return tuple(value)


def _client(value: object, base: Path) -> ClientSettings:
    fields = {
        "id",
        "name",
        "executable",
        "tested_versions",
        "capabilities",
        "sandbox",
        "approval_policy",
        "arguments",
        "container",
        "adapter_kind",
    }
    data = _table(value, fields)
    capabilities = _table(data.get("capabilities", {}), {cap.value for cap in Capability})
    versions = _strings(data["tested_versions"])
    if not versions or len(set(versions)) != len(versions):
        raise ConfigurationError("tested_versions must be nonempty and unique")
    container = None
    if "container" in data:
        settings = _table(
            data["container"],
            {
                "image",
                "socket",
                "client_executable",
                "credential_volume",
                "python_executable",
                "nested_sandbox",
                "credential_layout",
            },
        )
        nested = settings.get("nested_sandbox", False)
        v.boolean(nested, "nested_sandbox")
        assert isinstance(nested, bool)
        container = ContainerSettings(
            _string(settings["image"]),
            (base / Path(_string(settings["socket"])).expanduser()).absolute(),
            _string(settings.get("client_executable", "/usr/local/bin/codex")),
            _string(settings["credential_volume"]) if "credential_volume" in settings else None,
            _string(settings.get("python_executable", "/usr/local/bin/python3")),
            nested,
            CredentialLayout(_string(settings.get("credential_layout", "codex"))),
        )
    return ClientSettings(
        UUID(_string(data["id"])),
        _string(data["name"]),
        _string(data["executable"]),
        versions,
        Capabilities(
            **{
                cap.value: Support(_string(capabilities.get(cap.value, "unknown")))
                for cap in Capability
            }
        ),
        SandboxMode(_string(data["sandbox"])),
        ApprovalPolicy(_string(data.get("approval_policy", "on-request"))),
        _strings(data.get("arguments", []), empty=True),
        container,
        _string(data.get("adapter_kind", "codex")),
    )
