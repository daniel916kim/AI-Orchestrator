"""Small runtime validators for values crossing domain boundaries."""

import math
from datetime import datetime, timedelta
from enum import Enum
from pathlib import PurePosixPath
from uuid import UUID


def text(value: object, name: str, *, empty: bool = False) -> None:
    if not isinstance(value, str) or "\x00" in value or (not empty and not value.strip()):
        raise ValueError(f"{name} must be {'a' if empty else 'a nonempty'} string without NUL")


def identifier(value: object, name: str) -> None:
    if not isinstance(value, UUID):
        raise ValueError(f"{name} must be a UUID")


def integer(value: object, name: str, *, minimum: int | None = None) -> None:
    if type(value) is not int or (minimum is not None and value < minimum):
        raise ValueError(f"{name} must be an integer" + (f" >= {minimum}" if minimum else ""))


def boolean(value: object, name: str) -> None:
    if type(value) is not bool:
        raise ValueError(f"{name} must be a boolean")


def number(value: object, name: str) -> None:
    if (
        isinstance(value, bool)
        or not isinstance(value, (int, float))
        or not math.isfinite(value)
        or value < 0
    ):
        raise ValueError(f"{name} must be finite and nonnegative")


def utc(value: object, name: str) -> None:
    if not isinstance(value, datetime) or value.utcoffset() != timedelta(0):
        raise ValueError(f"{name} must be a timezone-aware UTC datetime")


def enum(value: object, kind: type[Enum], name: str) -> None:
    if not isinstance(value, kind):
        raise ValueError(f"{name} must be {kind.__name__}")


def relative_path(value: object, name: str) -> None:
    text(value, name)
    assert isinstance(value, str)
    path = PurePosixPath(value)
    if path.is_absolute() or ".." in path.parts or "\\" in value or path.as_posix() != value:
        raise ValueError(f"{name} must be a normalized relative POSIX path")
    if value == ".":
        raise ValueError(f"{name} must reference a file")


def unique_tuple(value: object, kind: type[object], name: str) -> None:
    if not isinstance(value, tuple) or any(not isinstance(item, kind) for item in value):
        raise ValueError(f"{name} must be a tuple of {kind.__name__} values")
    if len(set(value)) != len(value):
        raise ValueError(f"{name} must contain unique values")
