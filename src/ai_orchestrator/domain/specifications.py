"""Shared explicit-specification records and path validation."""

import re
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from . import validation as v
from .models import RunLimits

FINAL_MESSAGE = ".ai-orchestrator-final.txt"
INPUT_DIRECTORY = ".ai-orchestrator-inputs"


class SpecificationError(ValueError):
    """Malformed task specification, without echoing sensitive values."""


def _object(value: object, allowed: set[str]) -> dict[str, object]:
    if not isinstance(value, Mapping) or any(key not in allowed for key in value):
        raise SpecificationError("object contains unknown fields or is not a mapping")
    return dict(value)


def _text(value: object) -> str:
    v.text(value, "specification field")
    assert isinstance(value, str)
    return value


def _file_reference(value: str) -> None:
    v.relative_path(value, "workspace file")
    if any(
        part.casefold() in {".git", ".ai-orchestrator", FINAL_MESSAGE} for part in Path(value).parts
    ):
        raise SpecificationError(
            "output/check paths cannot target reserved application or Git files"
        )


@dataclass(frozen=True, slots=True)
class CheckSpec:
    name: str
    argv: tuple[str, ...]
    cwd: str = "."
    timeout_seconds: float = 60
    expected_exit_code: int = 0

    def __post_init__(self) -> None:
        v.text(self.name, "check name")
        if not isinstance(self.argv, tuple) or not self.argv:
            raise SpecificationError("check argv must be a nonempty tuple")
        for argument in self.argv:
            v.text(argument, "check argument", empty=True)
        if not self.argv[0].strip() or self.argv[0].startswith("-"):
            raise SpecificationError("check argv must start with an executable")
        if self.cwd != ".":
            _file_reference(self.cwd)
        v.number(self.timeout_seconds, "check deadline")
        if self.timeout_seconds <= 0:
            raise SpecificationError("check deadline must be positive")
        v.integer(self.expected_exit_code, "expected exit code", minimum=0)
        if self.expected_exit_code > 255:
            raise SpecificationError("expected exit code must be between 0 and 255")

    @classmethod
    def from_mapping(cls, value: object) -> "CheckSpec":
        data = _object(value, {"name", "argv", "cwd", "timeout_seconds", "expected_exit_code"})
        argv = data["argv"]
        if not isinstance(argv, list):
            raise SpecificationError("check argv must be an array")
        timeout = data.get("timeout_seconds", 60)
        code = data.get("expected_exit_code", 0)
        v.number(timeout, "check deadline")
        v.integer(code, "expected exit code", minimum=0)
        assert isinstance(timeout, (float, int)) and isinstance(code, int)
        return cls(
            _text(data["name"]),
            tuple(_text(arg) if arg != "" else "" for arg in argv),
            _text(data.get("cwd", ".")),
            float(timeout),
            code,
        )


@dataclass(frozen=True, slots=True)
class ArtifactRule:
    path: str
    expected_text: str | None = None
    expected_sha256: str | None = None
    max_bytes: int = 16 * 1024 * 1024

    def __post_init__(self) -> None:
        _file_reference(self.path)
        v.integer(self.max_bytes, "artifact byte limit", minimum=0)
        if self.expected_text is not None:
            v.text(self.expected_text, "expected artifact text", empty=True)
            self.expected_text.encode("utf-8")
        if self.expected_sha256 is not None:
            if (
                not isinstance(self.expected_sha256, str)
                or len(self.expected_sha256) != 64
                or any(c not in "0123456789abcdef" for c in self.expected_sha256)
            ):
                raise SpecificationError("expected artifact hash must be lowercase SHA-256 hex")

    @classmethod
    def from_mapping(cls, value: object) -> "ArtifactRule":
        data = _object(value, {"path", "expected_text", "expected_sha256", "max_bytes"})
        expected, digest, limit = (
            data.get("expected_text"),
            data.get("expected_sha256"),
            data.get("max_bytes", 16 * 1024 * 1024),
        )
        if expected is not None:
            v.text(expected, "expected artifact text", empty=True)
        if digest is not None:
            v.text(digest, "expected artifact hash")
        v.integer(limit, "artifact byte limit", minimum=0)
        assert expected is None or isinstance(expected, str)
        assert digest is None or isinstance(digest, str)
        assert isinstance(limit, int)
        return cls(_text(data["path"]), expected, digest, limit)


@dataclass(frozen=True, slots=True)
class LimitOverrides:
    active_seconds_per_task: float | None = None
    transcript_bytes_per_session: int | None = None

    def __post_init__(self) -> None:
        if self.active_seconds_per_task is not None:
            v.number(self.active_seconds_per_task, "active deadline")
            if self.active_seconds_per_task <= 0:
                raise SpecificationError("active deadline must be positive")
        if self.transcript_bytes_per_session is not None:
            v.integer(self.transcript_bytes_per_session, "transcript cap", minimum=0)

    def apply(self, defaults: RunLimits) -> RunLimits:
        return RunLimits(
            defaults.max_sessions,
            self.active_seconds_per_task
            if self.active_seconds_per_task is not None
            else defaults.active_seconds_per_task,
            self.transcript_bytes_per_session
            if self.transcript_bytes_per_session is not None
            else defaults.transcript_bytes_per_session,
        )


def _key(value: object) -> str:
    key = _text(value)
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9_-]{0,63}", key):
        raise SpecificationError("task key must be a local identifier of at most 64 characters")
    return key


@dataclass(frozen=True, slots=True)
class ArtifactBinding:
    dependency: str
    artifact: str
    input_path: str

    def __post_init__(self) -> None:
        _key(self.dependency)
        _file_reference(self.artifact)
        _file_reference(self.input_path)
        if Path(self.input_path).parts[0] != INPUT_DIRECTORY:
            raise SpecificationError("artifact inputs must be below .ai-orchestrator-inputs/")
        if len(Path(self.input_path).parts) < 2:
            raise SpecificationError("artifact input must name a file")

    @classmethod
    def from_mapping(cls, value: object) -> "ArtifactBinding":
        data = _object(value, {"dependency", "artifact", "input_path"})
        return cls(_text(data["dependency"]), _text(data["artifact"]), _text(data["input_path"]))
