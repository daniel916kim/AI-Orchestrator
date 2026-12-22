"""Versioned metadata serialization with a fixed domain-type whitelist."""

import json
from collections.abc import Callable
from dataclasses import fields, is_dataclass
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from types import UnionType
from typing import cast, get_args, get_origin, get_type_hints
from uuid import UUID

from ai_orchestrator.domain import models

RECORD_TYPES = (
    models.Run,
    models.Task,
    models.Attempt,
    models.ClientProfile,
    models.Session,
    models.Workspace,
    models.Artifact,
    models.InputRequest,
)
_VALUE_TYPES = (
    *RECORD_TYPES,
    models.AttemptRef,
    models.RunLimits,
    models.CompletionCriteria,
    models.Capabilities,
    models.ContainerSettings,
    models.ProcessIdentity,
    models.TerminalSize,
    models.CheckResult,
    models.Usage,
    models.Failure,
    models.AttemptResult,
)


def encode(record: object) -> str:
    if type(record) not in RECORD_TYPES:
        raise ValueError("only persistable domain records may be serialized")
    return json.dumps(
        {"version": 1, "record": _encode(record)},
        ensure_ascii=False,
        allow_nan=False,
        sort_keys=True,
        separators=(",", ":"),
    )


def decode[T](kind: type[T], payload: str) -> T:
    if kind not in RECORD_TYPES:
        raise ValueError("unsupported persisted record type")
    value: object = json.loads(payload, parse_constant=_invalid_constant, object_pairs_hook=_pairs)
    if (
        not isinstance(value, dict)
        or set(value) != {"version", "record"}
        or type(value["version"]) is not int
        or value["version"] != 1
    ):
        raise ValueError("unsupported record schema")
    return cast(T, _decode(kind, value["record"]))


def _invalid_constant(value: str) -> object:
    raise ValueError("non-finite JSON numbers are not supported")


def _pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate JSON metadata keys are not supported")
        result[key] = value
    return result


def _encode(value: object) -> object:
    if isinstance(value, (UUID, Path, StrEnum)):
        return str(value)
    if isinstance(value, datetime):
        return value.isoformat()
    if type(value) in _VALUE_TYPES and is_dataclass(value) and not isinstance(value, type):
        return {field.name: _encode(getattr(value, field.name)) for field in fields(value)}
    if isinstance(value, tuple):
        return [_encode(item) for item in value]
    if value is None or type(value) in (str, bool, int, float):
        return value
    raise ValueError("unsupported metadata value")


def _decode(kind: object, value: object) -> object:
    origin = get_origin(kind)
    if origin is UnionType:
        for option in get_args(kind):
            try:
                return _decode(option, value)
            except ValueError:
                pass
        raise ValueError("metadata value does not match its declared type")
    if origin is tuple:
        if not isinstance(value, list):
            raise ValueError("persisted tuple must be an array")
        return tuple(_decode(get_args(kind)[0], item) for item in value)
    if kind is type(None) and value is None:
        return None
    if kind in (str, bool, int, float):
        if type(value) is kind or (kind is float and type(value) is int):
            return value
        raise ValueError("metadata primitive has the wrong type")
    if kind in (UUID, Path, datetime):
        if not isinstance(value, str):
            raise ValueError("persisted identifier/path/time must be a string")
        if kind is datetime:
            return datetime.fromisoformat(value)
        return UUID(value) if kind is UUID else Path(value)
    if isinstance(kind, type) and issubclass(kind, StrEnum):
        if not isinstance(value, str):
            raise ValueError("persisted enum must be a string")
        return kind(value)
    if kind in _VALUE_TYPES and isinstance(kind, type) and is_dataclass(kind):
        if (
            kind is models.ContainerSettings
            and isinstance(value, dict)
            and set(value) == {field.name for field in fields(kind)} - {"credential_layout"}
        ):
            value = {**value, "credential_layout": models.CredentialLayout.CODEX.value}
        if (
            kind is models.ClientProfile
            and isinstance(value, dict)
            and set(value) == {field.name for field in fields(kind)} - {"container"}
        ):
            value = {**value, "container": None}
        if (
            kind is models.Task
            and isinstance(value, dict)
            and set(value) == {field.name for field in fields(kind)} - {"specification_digest"}
        ):
            value = {**value, "specification_digest": None}
        if (
            kind is models.CheckResult
            and isinstance(value, dict)
            and set(value) == {"name", "status", "exit_code"}
        ):
            # Existing version-1 records used zero as the implicit expectation.
            value = {**value, "expected_exit_code": 0}
        if not isinstance(value, dict) or set(value) != {field.name for field in fields(kind)}:
            raise ValueError("persisted fields do not match the declared record")
        hints = get_type_hints(kind)
        constructor = cast(Callable[..., object], kind)
        return constructor(**{name: _decode(hint, value[name]) for name, hint in hints.items()})
    raise ValueError("unsupported metadata type")
