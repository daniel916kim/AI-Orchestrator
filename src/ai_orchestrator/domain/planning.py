"""Immutable goal authority and model-authored proposal contracts."""

import hashlib
import json
from dataclasses import asdict, dataclass, is_dataclass
from enum import StrEnum
from pathlib import Path
from typing import cast

from ai_orchestrator.adapters.requirements import TaskRequirements

from . import validation as v
from .models import RunLimits
from .models import SessionRole as SessionRole
from .specifications import ArtifactBinding, CheckSpec, SpecificationError, _file_reference, _key

MAX_DOCUMENT_BYTES = 128 * 1024
MAX_STRING_BYTES = 32 * 1024
MAX_JSON_DEPTH = 16
MAX_CONTEXT_BYTES = 32 * 1024


def bounded_json(value: object, *, max_bytes: int = MAX_DOCUMENT_BYTES) -> bytes:
    """Bound traversal before encoding, including programmatic/cyclic inputs."""

    visited = 0
    string_bytes = 0

    def visit(item: object, depth: int) -> None:
        nonlocal visited, string_bytes
        visited += 1
        if visited > max_bytes:
            raise SpecificationError("planning JSON exceeds item limit")
        if depth > MAX_JSON_DEPTH:
            raise SpecificationError("planning JSON nesting exceeds limit")
        if isinstance(item, str):
            v.text(item, "planning string", empty=True)
            size = len(item.encode("utf-8"))
            string_bytes += size
            if string_bytes > max_bytes or size > MAX_STRING_BYTES:
                raise SpecificationError("planning string exceeds byte limit")
        elif isinstance(item, dict):
            if len(item) > MAX_DOCUMENT_BYTES:
                raise SpecificationError("planning object exceeds item limit")
            for key, child in item.items():
                if not isinstance(key, str):
                    raise SpecificationError("JSON keys must be strings")
                visit(key, depth + 1)
                visit(child, depth + 1)
        elif isinstance(item, (list, tuple)):
            if len(item) > MAX_DOCUMENT_BYTES:
                raise SpecificationError("planning array exceeds item limit")
            for child in item:
                visit(child, depth + 1)
        elif item is not None and type(item) not in (int, float, bool):
            raise SpecificationError("unsupported planning JSON value")

    try:
        visit(value, 0)
        raw = json.dumps(
            value, ensure_ascii=False, sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        if len(raw) > max_bytes:
            raise SpecificationError("planning document exceeds byte limit")
        return raw
    except (ValueError, TypeError, UnicodeError, RecursionError):
        raise SpecificationError("invalid or oversized planning JSON") from None


def _mapping(record: object) -> dict[str, object]:
    def convert(value: object) -> object:
        if isinstance(value, Path):
            return str(value)
        if isinstance(value, dict):
            return {key: convert(child) for key, child in value.items()}
        if isinstance(value, (tuple, list)):
            return [convert(child) for child in value]
        return value

    assert is_dataclass(record) and not isinstance(record, type)
    return cast(dict[str, object], convert(asdict(record)))


class AcceptanceMode(StrEnum):
    REVIEW = "review"
    VALIDATED = "validated"


@dataclass(frozen=True, slots=True)
class PlanningLimits:
    max_tasks: int = 64
    max_edges: int = 256
    proposal_bytes: int = MAX_DOCUMENT_BYTES
    graph_bytes: int = MAX_DOCUMENT_BYTES
    context_bytes: int = MAX_CONTEXT_BYTES
    synthesis_bytes: int = MAX_DOCUMENT_BYTES
    brief_bytes: int = MAX_STRING_BYTES

    def __post_init__(self) -> None:
        for name, ceiling, minimum in (
            ("max_tasks", 64, 1),
            ("max_edges", 256, 0),
            ("proposal_bytes", MAX_DOCUMENT_BYTES, 1),
            ("graph_bytes", MAX_DOCUMENT_BYTES, 1),
            ("context_bytes", MAX_CONTEXT_BYTES, 0),
            ("brief_bytes", MAX_STRING_BYTES, 1),
            ("synthesis_bytes", MAX_DOCUMENT_BYTES, 1),
        ):
            value = getattr(self, name)
            v.integer(value, name, minimum=minimum)
            if value > ceiling:
                raise SpecificationError("planning limit exceeds supported ceiling")


@dataclass(frozen=True, slots=True)
class RoleContract:
    profile: str
    active_seconds: float

    def __post_init__(self) -> None:
        v.text(self.profile, "role profile")
        v.number(self.active_seconds, "role active time")
        if self.active_seconds == 0:
            raise SpecificationError("role active time must be positive")
        object.__setattr__(self, "active_seconds", float(self.active_seconds))


@dataclass(frozen=True, slots=True)
class GoalSpec:
    goal: str
    repository: Path
    base_revision: str
    allowed_profiles: tuple[str, ...]
    requirements: TaskRequirements
    limits: RunLimits
    planner: RoleContract
    synthesis: RoleContract | None = None
    planning_limits: PlanningLimits = PlanningLimits()
    checks: tuple[CheckSpec, ...] = ()
    required_checks: tuple[str, ...] = ()
    combined_checks: tuple[str, ...] = ()
    context: tuple[str, ...] = ()
    acceptance_mode: AcceptanceMode = AcceptanceMode.REVIEW
    schema_version: int = 4

    def __post_init__(self) -> None:
        v.integer(self.schema_version, "goal schema version")
        if self.schema_version != 4:
            raise SpecificationError("unsupported goal specification version")
        v.text(self.goal, "goal")
        if not isinstance(self.repository, Path) or not self.repository.is_absolute():
            raise SpecificationError("repository must be an absolute Path")
        v.text(self.base_revision, "base revision")
        if self.base_revision.startswith("-"):
            raise SpecificationError("base revision cannot be a Git option")
        v.unique_tuple(self.allowed_profiles, str, "allowed profiles")
        if not 1 <= len(self.allowed_profiles) <= 64:
            raise SpecificationError("allowed profiles must contain 1–64 names")
        for name in self.allowed_profiles:
            v.text(name, "allowed profile")
        if not isinstance(self.requirements, TaskRequirements) or not self.requirements.needs_write:
            raise SpecificationError("goal execution requires writable artifact workspaces")
        if not isinstance(self.limits, RunLimits) or not isinstance(
            self.planning_limits, PlanningLimits
        ):
            raise SpecificationError("invalid goal execution limits")
        roles = (self.planner,) if self.synthesis is None else (self.planner, self.synthesis)
        for role in roles:
            if not isinstance(role, RoleContract) or role.profile not in self.allowed_profiles:
                raise SpecificationError("role profile must be explicitly authorized")
        v.enum(self.acceptance_mode, AcceptanceMode, "acceptance mode")
        v.unique_tuple(self.checks, CheckSpec, "authorized checks")
        names = {check.name for check in self.checks}
        if len(names) != len(self.checks) or len(self.checks) > 64:
            raise SpecificationError("authorized checks must have unique names and fit bounds")
        for references in (self.required_checks, self.combined_checks):
            v.unique_tuple(references, str, "check references")
            if any(name not in names for name in references):
                raise SpecificationError("unknown authorized check reference")
        v.unique_tuple(self.context, str, "context")
        if (
            sum(len(text.encode("utf-8")) for text in self.context)
            > self.planning_limits.context_bytes
        ):
            raise SpecificationError("goal context exceeds byte limit")
        object.__setattr__(
            self,
            "limits",
            RunLimits(
                self.limits.max_sessions,
                float(self.limits.active_seconds_per_task),
                self.limits.transcript_bytes_per_session,
            ),
        )
        bounded_json(self.to_mapping())

    def to_mapping(self) -> dict[str, object]:
        result = _mapping(self)
        result["checks"] = [
            dict(asdict(check), argv=list(check.argv), timeout_seconds=float(check.timeout_seconds))
            for check in self.checks
        ]
        return result


@dataclass(frozen=True, slots=True)
class ProposedTask:
    key: str
    brief: str
    artifact_paths: tuple[str, ...]
    dependencies: tuple[str, ...] = ()
    artifact_inputs: tuple[ArtifactBinding, ...] = ()
    profile_preferences: tuple[str, ...] = ()
    checks: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        _key(self.key)
        v.text(self.brief, "proposed brief")
        for values, kind, name in (
            (self.artifact_paths, str, "outputs"),
            (self.dependencies, str, "dependencies"),
            (self.artifact_inputs, ArtifactBinding, "artifact inputs"),
            (self.profile_preferences, str, "profile preferences"),
            (self.checks, str, "checks"),
        ):
            v.unique_tuple(values, kind, name)
            if len(values) > 64:
                raise SpecificationError("proposal task items exceed limit")
        if not self.artifact_paths:
            raise SpecificationError("proposed tasks require declared outputs")
        for path in self.artifact_paths:
            _file_reference(path)
        for dependency in self.dependencies:
            _key(dependency)
        for name in (*self.profile_preferences, *self.checks):
            v.text(name, "proposal reference")
        bounded_json(_mapping(self))


@dataclass(frozen=True, slots=True)
class PlanProposal:
    tasks: tuple[ProposedTask, ...]
    schema_version: int = 1

    def __post_init__(self) -> None:
        v.integer(self.schema_version, "proposal schema version")
        if self.schema_version != 1:
            raise SpecificationError("unsupported proposal version")
        v.unique_tuple(self.tasks, ProposedTask, "proposed tasks")
        if not 1 <= len(self.tasks) <= 64 or len({task.key for task in self.tasks}) != len(
            self.tasks
        ):
            raise SpecificationError("proposal task count or keys invalid")
        if sum(len(task.dependencies) for task in self.tasks) > 256:
            raise SpecificationError("proposal dependency edge limit exceeded")
        bounded_json(self.to_mapping())

    def to_mapping(self) -> dict[str, object]:
        return _mapping(self)


@dataclass(frozen=True, slots=True)
class AuthorityEnvelope:
    specification: GoalSpec

    def __post_init__(self) -> None:
        if not isinstance(self.specification, GoalSpec):
            raise SpecificationError("invalid authority specification")
        commit = self.specification.base_revision
        if len(commit) not in (40, 64) or any(char not in "0123456789abcdef" for char in commit):
            raise SpecificationError("authority requires a resolved committed base")
        v.number(self.maximum_active_seconds, "maximum authorized active time")
        bounded_json(self.to_mapping())

    @property
    def maximum_active_seconds(self) -> float:
        spec = self.specification
        return (
            spec.planning_limits.max_tasks * spec.limits.active_seconds_per_task
            + spec.planner.active_seconds
            + (spec.synthesis.active_seconds if spec.synthesis else 0)
        )

    def to_mapping(self) -> dict[str, object]:
        return {
            "schema_version": 1,
            "specification": self.specification.to_mapping(),
            "session_counts": {
                "planner": 1,
                "workers": self.specification.planning_limits.max_tasks,
                "synthesis": int(self.specification.synthesis is not None),
            },
            "maximum_active_seconds": self.maximum_active_seconds,
        }

    def fingerprint(self) -> str:
        return hashlib.sha256(bounded_json(self.to_mapping())).hexdigest()


class RunPhase(StrEnum):
    PLANNING = "planning"
    PROPOSAL_REVIEW = "proposal_review"
    WORKER_EXECUTION = "worker_execution"
    INTEGRATION_VALIDATION = "integration_validation"
    SYNTHESIS = "synthesis"
    COMPLETE = "complete"
    REJECTED = "rejected"
    CANCELLED = "cancelled"
    INTERRUPTED = "interrupted"
