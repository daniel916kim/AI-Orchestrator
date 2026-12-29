"""Bounded planning input and authority policy; no admission or client launch."""

import json
import os
import stat
from dataclasses import asdict, replace
from pathlib import Path
from typing import cast
from uuid import uuid4

from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.adapters.selection import select_profile
from ai_orchestrator.config import DEFAULT_LIMITS, AppConfig
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import RunLimits
from ai_orchestrator.domain.planning import (
    MAX_DOCUMENT_BYTES,
    AcceptanceMode,
    AuthorityEnvelope,
    GoalSpec,
    PlanningLimits,
    PlanProposal,
    ProposedTask,
    RoleContract,
    bounded_json,
)
from ai_orchestrator.domain.specifications import (
    ArtifactBinding,
    CheckSpec,
    SpecificationError,
    _object,
    _text,
)
from ai_orchestrator.storage.paths import require_private

from .submission import RunSpec, execution_brief
from .workspaces import inspect_repository


def _array(value: object) -> list[object]:
    if not isinstance(value, list):
        raise SpecificationError("planning field must be an array")
    return value


def _strings(value: object) -> tuple[str, ...]:
    return tuple(_text(item) for item in _array(value))


def _role(value: object, default_seconds: float) -> RoleContract:
    data = _object(value, {"profile", "active_seconds"})
    seconds = data.get("active_seconds", default_seconds)
    if isinstance(seconds, bool) or not isinstance(seconds, (int, float)):
        raise SpecificationError("role time must be numeric")
    return RoleContract(_text(data["profile"]), seconds)


def parse_goal(value: object, *, base_dir: Path, defaults: RunLimits = DEFAULT_LIMITS) -> GoalSpec:
    """Normalize defaults without state creation, executable discovery or Git access."""
    try:
        bounded_json(value)
        data = _object(value, set(GoalSpec.__dataclass_fields__))
        if type(data["schema_version"]) is not int or data["schema_version"] != 4:
            raise SpecificationError("unsupported goal specification version")
        limit_data = _object(data.get("limits", {}), set(RunLimits.__dataclass_fields__))
        # RunLimits performs strict numeric/boolean checking before coercion.
        limits = RunLimits(**(asdict(defaults) | limit_data))
        req_data = _object(data.get("requirements", {}), set(TaskRequirements.__dataclass_fields__))
        for option in req_data.values():
            v.boolean(option, "requirement")
        requirements = TaskRequirements(
            **({"needs_write": True} | {key: bool(option) for key, option in req_data.items()})
        )
        cap_data = _object(
            data.get("planning_limits", {}), set(PlanningLimits.__dataclass_fields__)
        )
        for option in cap_data.values():
            v.integer(option, "planning limit", minimum=0)
        caps = PlanningLimits(**{key: cast(int, option) for key, option in cap_data.items()})
        synthesis = data.get("synthesis")
        return GoalSpec(
            goal=_text(data["goal"]),
            repository=(base_dir / _text(data["repository"])).absolute(),
            base_revision=_text(data["base_revision"]),
            allowed_profiles=_strings(data["allowed_profiles"]),
            requirements=requirements,
            limits=limits,
            planner=_role(data["planner"], limits.active_seconds_per_task),
            synthesis=None
            if synthesis is None
            else _role(synthesis, limits.active_seconds_per_task),
            planning_limits=caps,
            checks=tuple(CheckSpec.from_mapping(item) for item in _array(data.get("checks", []))),
            required_checks=_strings(data.get("required_checks", [])),
            combined_checks=_strings(data.get("combined_checks", [])),
            context=_strings(data.get("context", [])),
            acceptance_mode=AcceptanceMode(_text(data.get("acceptance_mode", "review"))),
        )
    except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
        raise SpecificationError(
            "invalid goal specification: check fields, policy and bounds"
        ) from None


def parse_proposal(value: object, authority: AuthorityEnvelope) -> PlanProposal:
    """Reject model-supplied authority and validate the complete proposed topology."""
    try:
        caps = authority.specification.planning_limits
        bounded_json(value, max_bytes=caps.proposal_bytes)
        data = _object(value, {"schema_version", "tasks"})
        if type(data["schema_version"]) is not int or data["schema_version"] != 1:
            raise SpecificationError("unsupported proposal version")
        tasks: list[ProposedTask] = []
        for item in _array(data["tasks"]):
            task = _object(item, set(ProposedTask.__dataclass_fields__))
            tasks.append(
                ProposedTask(
                    key=_text(task["key"]),
                    brief=_text(task["brief"]),
                    artifact_paths=_strings(task["artifact_paths"]),
                    dependencies=_strings(task.get("dependencies", [])),
                    artifact_inputs=tuple(
                        ArtifactBinding.from_mapping(binding)
                        for binding in _array(task.get("artifact_inputs", []))
                    ),
                    profile_preferences=_strings(task.get("profile_preferences", [])),
                    checks=_strings(task.get("checks", [])),
                )
            )
        proposal = PlanProposal(tuple(tasks))
        proposal_graph(proposal, authority)
        return proposal
    except (KeyError, TypeError, ValueError, OverflowError, RecursionError):
        raise SpecificationError(
            "invalid plan proposal: check fields, authority and graph bounds"
        ) from None


def proposal_graph(proposal: PlanProposal, authority: AuthorityEnvelope) -> RunSpec:
    """Pure structural validation; adequacy for the user's goal still requires review."""
    spec = authority.specification
    caps = spec.planning_limits
    bounded_json(proposal.to_mapping(), max_bytes=caps.proposal_bytes)
    if (
        len(proposal.tasks) > caps.max_tasks
        or sum(len(t.dependencies) for t in proposal.tasks) > caps.max_edges
    ):
        raise SpecificationError("proposal exceeds authorized task or edge count")
    checks = {check.name: check for check in spec.checks}
    tasks: list[dict[str, object]] = []
    for task in proposal.tasks:
        if any(name not in spec.allowed_profiles for name in task.profile_preferences):
            raise SpecificationError("proposal profile preference is not authorized")
        if any(name not in checks for name in task.checks):
            raise SpecificationError("proposal check reference is not authorized")
        names = tuple(dict.fromkeys((*spec.required_checks, *task.checks)))
        tasks.append(
            {
                "key": task.key,
                "brief": task.brief,
                "artifact_paths": list(task.artifact_paths),
                "dependencies": list(task.dependencies),
                "artifact_inputs": [asdict(binding) for binding in task.artifact_inputs],
                "client_candidates": list(task.profile_preferences or spec.allowed_profiles),
                "checks": [
                    asdict(checks[name]) | {"argv": list(checks[name].argv)} for name in names
                ],
            }
        )
    requirements = asdict(spec.requirements)
    del requirements["needs_write"]
    mapping: dict[str, object] = {
        "schema_version": 3,
        "goal": spec.goal,
        "repository": str(spec.repository),
        "base_revision": spec.base_revision,
        "client_candidates": list(spec.allowed_profiles),
        "requirements": requirements,
        "limits": asdict(spec.limits),
        "tasks": tasks,
        "combined_checks": [
            asdict(checks[name]) | {"argv": list(checks[name].argv)}
            for name in spec.combined_checks
        ],
    }
    bounded_json(mapping, max_bytes=caps.graph_bytes)
    graph = RunSpec.from_mapping(mapping, base_dir=spec.repository)
    bounded_json(graph.to_mapping(), max_bytes=caps.graph_bytes)
    for graph_task in graph.tasks:
        # Reject briefs that cannot fit even before workspace instructions/handoffs.
        # Preparation rechecks the exact composed brief with its actual paths/context.
        brief = execution_brief(graph_task.execution, Path("/workspace"), spec.base_revision, ())
        if len(brief.encode("utf-8")) > caps.brief_bytes:
            raise SpecificationError("proposed composed brief exceeds authorized byte limit")
    return graph


def _load_json(path: Path, max_bytes: int, *, planning_bounds: bool = True) -> object:
    def unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
        result: dict[str, object] = {}
        for key, value in pairs:
            if key in result:
                raise SpecificationError("duplicate planning JSON field")
            result[key] = value
        return result

    try:
        descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
        with os.fdopen(descriptor, "rb") as stream:
            if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                raise SpecificationError("planning input must be a regular file")
            raw = stream.read(max_bytes + 1)
        if len(raw) > max_bytes:
            raise SpecificationError("planning input exceeds byte limit")
        value: object = json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs)
        if planning_bounds:
            bounded_json(value, max_bytes=max_bytes)
        return value
    except (UnicodeError, ValueError, RecursionError):
        raise SpecificationError("planning input must be bounded unique-key UTF-8 JSON") from None


def load_goal(path: Path, *, defaults: RunLimits = DEFAULT_LIMITS) -> GoalSpec:
    return parse_goal(
        _load_json(path, MAX_DOCUMENT_BYTES), base_dir=path.absolute().parent, defaults=defaults
    )


def load_proposal(path: Path, authority: AuthorityEnvelope) -> PlanProposal:
    return parse_proposal(
        _load_json(path, authority.specification.planning_limits.proposal_bytes), authority
    )


def normalize_authority(spec: GoalSpec, config: AppConfig) -> AuthorityEnvelope:
    """Preflight every allowed profile, then freeze the committed source without creating state."""
    if spec.limits.max_sessions > config.limits.max_sessions:
        raise SpecificationError("goal session cap exceeds configured capacity")
    for profile in spec.allowed_profiles:
        select_profile(config, profile, (), spec.requirements)
    snapshot = inspect_repository(spec.repository, spec.base_revision)
    authority = AuthorityEnvelope(
        replace(spec, repository=snapshot.repository, base_revision=snapshot.commit)
    )
    _authority_bytes(authority)
    return authority


def _authority_bytes(authority: AuthorityEnvelope) -> bytes:
    return bounded_json({"envelope": authority.to_mapping(), "digest": authority.fingerprint()})


def save_authority(path: Path, authority: AuthorityEnvelope) -> None:
    """Publish normalized metadata in an already-owned private metadata directory.

    Admission intent/transaction ownership belongs to the caller, as for spec.json.
    """
    payload = _authority_bytes(authority)
    require_private(path.parent, directory=True)
    if path.exists() or path.is_symlink():
        if load_authority(path) != authority:
            raise SpecificationError("saved authority is immutable")
        return
    temporary = path.with_name(f".{path.name}.{uuid4()}.tmp")
    try:
        with os.fdopen(
            os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
        ) as stream:
            stream.write(payload)
            stream.flush()
            os.fsync(stream.fileno())
        try:
            os.link(temporary, path)
        except FileExistsError:
            if load_authority(path) != authority:
                raise SpecificationError("saved authority is immutable") from None
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        temporary.unlink(missing_ok=True)


def load_authority(path: Path) -> AuthorityEnvelope:
    value = _object(_load_json(path, MAX_DOCUMENT_BYTES), {"envelope", "digest"})
    if set(value) != {"envelope", "digest"}:
        raise SpecificationError("saved authority requires an envelope and digest")
    data = _object(
        value["envelope"],
        {"schema_version", "specification", "session_counts", "maximum_active_seconds"},
    )
    if "specification" not in data:
        raise SpecificationError("saved authority requires its specification")
    envelope = AuthorityEnvelope(parse_goal(data["specification"], base_dir=path.absolute().parent))
    if (
        bounded_json(data) != bounded_json(envelope.to_mapping())
        or value["digest"] != envelope.fingerprint()
    ):
        raise SpecificationError("authority envelope or digest changed")
    return envelope


def load_submission(path: Path) -> GoalSpec | RunSpec:
    """Side-effect-free CLI parsing for explicit graphs and opt-in goals."""
    value = _load_json(path, MAX_DOCUMENT_BYTES, planning_bounds=False)
    if isinstance(value, dict) and value.get("schema_version") == 4:
        return parse_goal(value, base_dir=path.absolute().parent)
    return RunSpec.from_mapping(value, base_dir=path.absolute().parent)
