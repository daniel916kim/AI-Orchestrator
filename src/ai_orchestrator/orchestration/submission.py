"""Versioned task/graph specifications, atomic admission, and isolated preparation."""

import hashlib
import json
import os
import stat
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING
from uuid import UUID, uuid4

from ai_orchestrator.adapters.codex_profile import (
    FINAL_MESSAGE_FILENAME,
    MAX_PROMPT_BYTES,
)
from ai_orchestrator.adapters.registry import validate_profile
from ai_orchestrator.adapters.requirements import TaskRequirements
from ai_orchestrator.adapters.selection import Selection, select_profile
from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import (
    Attempt,
    AttemptRef,
    ClientProfile,
    CompletionCriteria,
    Run,
    Session,
    Task,
    TerminalSize,
    Workspace,
)
from ai_orchestrator.domain.specifications import ArtifactBinding as ArtifactBinding
from ai_orchestrator.domain.specifications import ArtifactRule as ArtifactRule
from ai_orchestrator.domain.specifications import CheckSpec as CheckSpec
from ai_orchestrator.domain.specifications import LimitOverrides as LimitOverrides
from ai_orchestrator.domain.specifications import SpecificationError as SpecificationError
from ai_orchestrator.domain.specifications import (
    _file_reference,
    _key,
    _object,
    _text,
)
from ai_orchestrator.domain.states import TaskState
from ai_orchestrator.storage.repositories import Store

from .workspaces import (
    create_workspace,
    inspect_repository,
    instruction_files,
    write_private_json,
)

if TYPE_CHECKING:
    from .coordinator import Dispatch

MAX_SPEC_BYTES = 128 * 1024
FINAL_MESSAGE = FINAL_MESSAGE_FILENAME


def _profile_name(value: object, routing: bool) -> str:
    if routing and value == "":
        return ""
    return _text(value)


def _candidates(value: object) -> tuple[str, ...]:
    if not isinstance(value, list):
        raise SpecificationError("client candidates must be an ordered array")
    result = tuple(_text(name) for name in value)
    v.unique_tuple(result, str, "client candidates")
    if len(result) > 64:
        raise SpecificationError("too many client candidates")
    return result


@dataclass(frozen=True, slots=True)
class TaskSpec:
    repository: Path
    base_revision: str
    brief: str
    artifact_paths: tuple[str, ...]
    client_profile: str
    checks: tuple[CheckSpec, ...] = ()
    limits: LimitOverrides = LimitOverrides()
    requirements: TaskRequirements = field(
        default_factory=lambda: TaskRequirements(needs_write=True)
    )
    schema_version: int = 1
    artifact_rules: tuple[ArtifactRule, ...] = ()
    client_candidates: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        v.integer(self.schema_version, "schema version")
        if self.schema_version not in (1, 3):
            raise SpecificationError("unsupported task specification schema version")
        if not isinstance(self.repository, Path) or not self.repository.is_absolute():
            raise SpecificationError("repository must be an absolute Path")
        v.text(str(self.repository), "repository")
        v.text(self.base_revision, "base revision")
        if self.base_revision.startswith("-"):
            raise SpecificationError("base revision cannot be a Git option")
        v.text(self.brief, "task brief")
        if len(self.brief.encode("utf-8")) > MAX_PROMPT_BYTES:
            raise SpecificationError("task brief exceeds supported argument framing")
        v.text(self.client_profile, "client profile", empty=self.schema_version == 3)
        v.unique_tuple(self.client_candidates, str, "client candidates")
        if self.schema_version != 3 and (
            self.client_candidates
            or (isinstance(self.requirements, TaskRequirements) and self.requirements.usage)
        ):
            raise SpecificationError("routing fields require specification version 3")
        if len(self.client_candidates) > 64:
            raise SpecificationError("too many client candidates")
        for name in self.client_candidates:
            v.text(name, "candidate profile")
        v.unique_tuple(self.checks, CheckSpec, "checks")
        CompletionCriteria(self.artifact_paths, tuple(check.name for check in self.checks))
        for reference in self.artifact_paths:
            _file_reference(reference)
        v.unique_tuple(self.artifact_rules, ArtifactRule, "artifact rules")
        if len({rule.path for rule in self.artifact_rules}) != len(self.artifact_rules) or any(
            rule.path not in self.artifact_paths for rule in self.artifact_rules
        ):
            raise SpecificationError("artifact rules must uniquely reference declared artifacts")
        if not isinstance(self.limits, LimitOverrides) or not isinstance(
            self.requirements, TaskRequirements
        ):
            raise SpecificationError("invalid execution requirements or limits")
        if not self.requirements.needs_write:
            raise SpecificationError("editing specifications must request a writable profile")

    @classmethod
    def from_mapping(cls, value: object, *, base_dir: Path) -> "TaskSpec":
        try:
            routing = (
                isinstance(value, Mapping)
                and type(value.get("schema_version")) is int
                and value.get("schema_version") == 3
            )
            data = _object(
                value,
                ({"client_candidates"} if routing else set())
                | {
                    "schema_version",
                    "repository",
                    "base_revision",
                    "brief",
                    "artifact_paths",
                    "client_profile",
                    "checks",
                    "limits",
                    "requirements",
                    "artifact_rules",
                },
            )
            artifacts, checks = data["artifact_paths"], data.get("checks", [])
            if not isinstance(artifacts, list) or not isinstance(checks, list):
                raise SpecificationError("artifacts and checks must be arrays")
            rules = data.get("artifact_rules", [])
            if not isinstance(rules, list):
                raise SpecificationError("artifact rules must be an array")
            requirements = _object(
                data.get("requirements", {}),
                ({"usage"} if routing else set())
                | {
                    "live_input",
                    "resume",
                    "forced_cleanup",
                    "repository_only_reads",
                    "deny_network",
                },
            )
            for required in requirements.values():
                v.boolean(required, "requirement")
            # Values were checked above; construct explicitly for static typing.
            options = {key: bool(option) for key, option in requirements.items()}
            limits = _object(
                data.get("limits", {}),
                {
                    "active_seconds_per_task",
                    "transcript_bytes_per_session",
                },
            )
            active, cap = (
                limits.get("active_seconds_per_task"),
                limits.get("transcript_bytes_per_session"),
            )
            if "active_seconds_per_task" in limits:
                v.number(active, "active deadline")
            if "transcript_bytes_per_session" in limits:
                v.integer(cap, "transcript cap", minimum=0)
            assert active is None or isinstance(active, (int, float))
            assert cap is None or isinstance(cap, int)
            version = data["schema_version"]
            v.integer(version, "schema version")
            assert isinstance(version, int)
            return cls(
                (base_dir / _text(data["repository"])).absolute(),
                _text(data["base_revision"]),
                _text(data["brief"]),
                tuple(_text(path) for path in artifacts),
                _profile_name(
                    data.get("client_profile", "") if routing else data["client_profile"], routing
                ),
                tuple(CheckSpec.from_mapping(check) for check in checks),
                LimitOverrides(active, cap),
                TaskRequirements(needs_write=True, **options),
                version,
                tuple(ArtifactRule.from_mapping(rule) for rule in rules),
                _candidates(data.get("client_candidates", [])),
            )
        except (KeyError, TypeError, ValueError):
            raise SpecificationError(
                "invalid task specification: check fields, paths, and value types"
            ) from None

    @classmethod
    def load(cls, path: Path) -> "TaskSpec":
        def unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
            result: dict[str, object] = {}
            for key, value in pairs:
                if key in result:
                    raise SpecificationError("duplicate task specification field")
                result[key] = value
            return result

        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
            with os.fdopen(descriptor, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise SpecificationError("task specification must be a regular file")
                raw = stream.read(MAX_SPEC_BYTES + 1)
            if len(raw) > MAX_SPEC_BYTES:
                raise SpecificationError("task specification is too large")
            return cls.from_mapping(
                json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs),
                base_dir=path.absolute().parent,
            )
        except (UnicodeError, json.JSONDecodeError):
            raise SpecificationError("task specification is not valid UTF-8 JSON") from None

    def to_mapping(self) -> dict[str, object]:
        requirements = asdict(self.requirements)
        del requirements["needs_write"]
        if self.schema_version != 3:
            del requirements["usage"]
        return {
            **(
                {"client_candidates": list(self.client_candidates)}
                if self.schema_version == 3
                else {}
            ),
            "schema_version": self.schema_version,
            "repository": str(self.repository),
            "base_revision": self.base_revision,
            "brief": self.brief,
            "artifact_paths": list(self.artifact_paths),
            "client_profile": self.client_profile,
            "checks": [
                {
                    **asdict(check),
                    "argv": list(check.argv),
                    "timeout_seconds": float(check.timeout_seconds),
                }
                for check in self.checks
            ],
            "limits": {
                key: float(value) if key == "active_seconds_per_task" else value
                for key, value in asdict(self.limits).items()
                if value is not None
            },
            "requirements": requirements,
            "artifact_rules": [asdict(rule) for rule in self.artifact_rules],
        }

    def fingerprint(self) -> str:
        encoded = json.dumps(
            self.to_mapping(), sort_keys=True, separators=(",", ":"), allow_nan=False
        ).encode("utf-8")
        return hashlib.sha256(encoded).hexdigest()


@dataclass(frozen=True, slots=True)
class PreparedSubmission:
    run: Run
    task: Task
    attempt: Attempt
    workspace: Workspace
    session: Session
    profile: ClientProfile
    metadata: Path
    warnings: tuple[str, ...]


def focused_brief(
    spec: TaskSpec, workspace: Workspace, instructions: tuple[str, ...], *, container: bool = False
) -> str:
    return execution_brief(
        spec, workspace.path, workspace.base_commit, instructions, container=container
    )


def execution_brief(
    spec: TaskSpec,
    workspace_path: Path,
    base_commit: str | None,
    instructions: tuple[str, ...],
    *,
    container: bool = False,
) -> str:
    sections = [
        "Task goal:\n" + spec.brief,
        f"Workspace: {Path('/workspace') if container else workspace_path}\n"
        f"Recorded committed base: {base_commit}\n"
        "Source uncommitted changes are excluded; work only in this isolated workspace. "
        "Dependencies provide ordering and declared artifacts only; "
        "source edits are not inherited.",
        "Required output files (relative to workspace):\n" + json.dumps(spec.artifact_paths),
        "Artifact content criteria:\n"
        + json.dumps([asdict(rule) for rule in spec.artifact_rules], ensure_ascii=False),
        (
            "Declared validation checks (executed independently by the controller on the host; "
            "do not run host executable paths inside the container or replace these commands):\n"
            if container
            else "Declared validation checks (do not replace these with generated commands):\n"
        )
        + json.dumps([asdict(check) for check in spec.checks], ensure_ascii=False),
        "Follow applicable AGENTS.md instructions for every file you edit. "
        "Instruction files in the committed workspace:\n" + json.dumps(instructions),
        "Permission boundaries: routine repository reads, isolated edits, "
        "and declared project checks "
        "only. Do not install software, broaden access, publish, send messages, push, deploy, or "
        "perform destructive/external writes without action-specific approval. "
        "Live approval/clarification and resume are unsupported in this exec profile; "
        "stop and report blocked work when they are required. Do not spawn agents. "
        "Do not write Git internals or orchestrator metadata. "
        "The workspace is not a filesystem/network sandbox; client controls still apply.",
        "Leave changes uncommitted and summarize artifacts, checks, "
        "and unresolved work in your final message.",
    ]
    prompt = "\n\n".join(sections)
    if len(prompt.encode("utf-8")) > MAX_PROMPT_BYTES:
        raise SpecificationError("composed task brief exceeds supported argument framing")
    return prompt


def prepare_submission(
    spec: TaskSpec, config: AppConfig, store: Store, *, dispatch: "Dispatch | None" = None
) -> PreparedSubmission:
    """Prepare files and persist one fresh attempt atomically; launch no client/checks.

    The future supervisor must hold its capacity/ownership lock before calling.
    Startup/version checks are repeated by the execution gate immediately before
    a later launch. Orphaned filesystem setup is not a dispatch queue.
    """
    if config.state_dir.resolve() != store.db.paths.root:
        raise ConfigurationError("configuration and store must use the same state directory")
    if store.db.connection.in_transaction:
        raise SpecificationError("workspace preparation cannot hold an outer database transaction")
    if dispatch is not None:
        reserved = store.db.connection.execute(
            "SELECT d.*,c.cancelled,c.ownership_lost,"
            "CASE WHEN t.role='synthesis' THEN i.workspace_path "
            "ELSE coalesce(r.repository,p.repository) END repository "
            "FROM dispatch_reservations d JOIN coordinators c ON c.run_id=d.run_id "
            "JOIN tasks t ON t.id=d.task_id "
            "LEFT JOIN integrations i ON i.run_id=d.run_id "
            "LEFT JOIN run_submissions r ON r.run_id=d.run_id "
            "LEFT JOIN planning_runs p ON p.run_id=d.run_id WHERE d.id=?",
            (str(dispatch.id),),
        ).fetchone()
        if (
            reserved is None
            or reserved["state"] != "preparing"
            or reserved["cancelled"]
            or reserved["ownership_lost"]
            or any(
                reserved[name] != str(getattr(dispatch, name))
                for name in ("run_id", "task_id", "attempt_id", "workspace_id", "session_id")
            )
            or Path(reserved["repository"]) != spec.repository.resolve()
            or store.tasks.get(dispatch.task_id).specification_digest != spec.fingerprint()
        ):
            raise SpecificationError("preparation requires the unchanged admitted reservation")
    role = dispatch is not None and store.tasks.get(dispatch.task_id).role.value != "worker"
    selected_name = spec.client_profile
    evidence = None
    if dispatch is not None:
        selected = store.db.connection.execute(
            "SELECT evidence FROM client_selections WHERE task_id=?", (str(dispatch.task_id),)
        ).fetchone()
        if selected is None and role:
            selected = store.db.connection.execute(
                "SELECT selection evidence FROM role_executions WHERE task_id=?",
                (str(dispatch.task_id),),
            ).fetchone()
        if selected is not None:
            evidence = json.loads(selected["evidence"])
            selected_name = str(evidence["selected_profile"])
    if spec.schema_version == 3 and evidence is None:
        raise SpecificationError("version-3 execution requires its durable client selection")
    if not selected_name:
        raise SpecificationError("capability routing requires durable admission")
    profile = config.select_client(selected_name, needs_write=True)
    validate_profile(profile, spec.requirements)
    if evidence is not None and (
        evidence["profile_id"] != str(profile.id)
        or evidence["adapter_kind"] != profile.adapter_kind
        or profile.tested_versions != (evidence["tested_version"],)
    ):
        raise ConfigurationError("selected client profile changed after admission")
    try:
        existing = store.profiles.get(profile.id)
    except KeyError:
        existing = None
    if existing is not None and existing != profile:
        raise ConfigurationError("changed client settings require a new profile ID")
    revision = spec.base_revision
    if dispatch is not None:
        revision = store.db.connection.execute(
            "SELECT base_commit FROM "
            + ("planning_runs" if role else "run_submissions")
            + " WHERE run_id=?",
            (str(dispatch.run_id),),
        ).fetchone()[0]
    if dispatch is not None and store.tasks.get(dispatch.task_id).role.value == "synthesis":
        revision = store.db.connection.execute(
            "SELECT checkpoint FROM run_syntheses WHERE run_id=? AND state='pending'",
            (str(dispatch.run_id),),
        ).fetchone()[0]
        if revision is None or revision != spec.base_revision:
            raise SpecificationError("synthesis requires its exact integration checkpoint")
    snapshot = inspect_repository(spec.repository, revision)
    now = datetime.now(UTC)
    run = (
        store.runs.get(dispatch.run_id)
        if dispatch
        else Run(uuid4(), spec.brief, spec.limits.apply(config.limits), now)
    )
    owner = (
        AttemptRef(run.id, dispatch.task_id, dispatch.attempt_id)
        if dispatch
        else AttemptRef(run.id, uuid4(), uuid4())
    )
    setup = create_workspace(
        store.db.paths,
        snapshot,
        owner,
        dispatch.workspace_id if dispatch else uuid4(),
        portable=profile.container is not None,
    )
    try:
        for reference in spec.artifact_paths:
            store.db.paths.artifact(setup.workspace.path, reference)
        for check in spec.checks:
            directory = (
                setup.workspace.path
                if check.cwd == "."
                else store.db.paths.artifact(setup.workspace.path, check.cwd)
            )
            if not directory.is_dir():
                raise SpecificationError(
                    "check working directory must exist in the selected snapshot"
                )
        final = setup.workspace.path / FINAL_MESSAGE
        if final.exists() or final.is_symlink():
            raise SpecificationError(
                "reserved final-message file already exists in the selected snapshot"
            )
        prompt = (
            spec.brief
            if role
            else focused_brief(
                spec,
                setup.workspace,
                instruction_files(setup.workspace.path),
                container=profile.container is not None,
            )
        )
        if role and any(
            (setup.workspace.path / path).exists() or (setup.workspace.path / path).is_symlink()
            for path in spec.artifact_paths
        ):
            raise SpecificationError("role output already exists in the recorded base")
        if dispatch is not None and not role:
            from .clarification import Clarifications
            from .coordinator import Coordinator
            from .handoffs import HandoffError, Handoffs

            coordinator_row = store.db.connection.execute(
                "SELECT owner_id FROM coordinators WHERE run_id=?", (str(dispatch.run_id),)
            ).fetchone()
            coordinator = Coordinator(store, dispatch.run_id, UUID(coordinator_row[0]))
            try:
                prompt += "\n\n" + Handoffs(coordinator).materialize(dispatch, setup.workspace.path)
            except (OSError, ValueError) as error:
                raise HandoffError(
                    "Declared input is missing, unsafe, modified or oversized"
                ) from error
            context = Clarifications(coordinator).context(dispatch.task_id)
            if len((prompt + context).encode("utf-8")) > MAX_PROMPT_BYTES:
                raise SpecificationError("composed graph brief exceeds supported argument framing")
            goal = store.db.connection.execute(
                "SELECT envelope FROM planning_runs WHERE run_id=?", (str(dispatch.run_id),)
            ).fetchone()
            if goal is not None:
                cap = json.loads(goal["envelope"])["specification"]["planning_limits"][
                    "brief_bytes"
                ]
                if len((prompt + context).encode("utf-8")) > cap:
                    raise SpecificationError("composed worker brief exceeds authorized byte limit")
        task = Task(
            owner.task_id,
            run.id,
            prompt,
            CompletionCriteria(spec.artifact_paths, tuple(check.name for check in spec.checks)),
            specification_digest=spec.fingerprint(),
        )
        if dispatch is not None:
            task = store.tasks.get(dispatch.task_id)
        attempt = Attempt(owner, profile.id, setup.workspace.id, task.criteria)
        session = Session(dispatch.session_id if dispatch else uuid4(), owner, TerminalSize(24, 80))
        warnings = (
            ("Source working changes are excluded; using only the recorded commit.",)
            if snapshot.source_dirty
            else ()
        )
        write_private_json(setup.metadata / "spec.json", spec.to_mapping())
        write_private_json(setup.metadata / "brief.json", {"brief": prompt, "warnings": warnings})
        setup.record("prepared")
        with store.db.transaction():
            # Recheck inside the transaction against a competing preparation.
            try:
                stored_profile = store.profiles.get(profile.id)
            except KeyError:
                store.profiles.add(profile)
            else:
                if stored_profile != profile:
                    raise ConfigurationError("changed client settings require a new profile ID")
            if dispatch is None:
                store.runs.add(run)
                store.tasks.add_many((task,), at=now)
            else:
                row = store.db.connection.execute(
                    "SELECT d.state,c.cancelled,c.ownership_lost FROM dispatch_reservations d "
                    "JOIN coordinators c ON c.run_id=d.run_id WHERE d.id=?",
                    (str(dispatch.id),),
                ).fetchone()
                if (
                    row is None
                    or row["state"] != "preparing"
                    or row["cancelled"]
                    or row["ownership_lost"]
                ):
                    raise SpecificationError("preparation fenced by cancellation or lost ownership")
                task = store.tasks.bind_brief(task, prompt, at=now)
            store.attempts.create(attempt, setup.workspace, session, at=now)
            if dispatch is None:
                task = store.tasks.transition(task, TaskState.READY, at=now)
        return PreparedSubmission(
            run, task, attempt, setup.workspace, session, profile, setup.metadata, warnings
        )
    except BaseException:
        setup.fail()
        raise


MAX_TASKS = 64
MAX_EDGES = 256
MAX_FIELD_BYTES = 32 * 1024
MAX_TASK_ITEMS = 64
INPUT_DIRECTORY = ".ai-orchestrator-inputs"


def _bounded_payload(value: object) -> None:
    """Apply the same bounds to IPC, file, and programmatic submissions."""

    def visit(item: object) -> None:
        if isinstance(item, str):
            v.text(item, "specification string", empty=True)
            if len(item.encode("utf-8")) > MAX_FIELD_BYTES:
                raise SpecificationError("specification string exceeds byte limit")
        elif isinstance(item, Mapping):
            for key, child in item.items():
                visit(key)
                visit(child)
        elif isinstance(item, (list, tuple)):
            for child in item:
                visit(child)

    visit(value)
    if len(json.dumps(value, ensure_ascii=False, allow_nan=False).encode()) > MAX_SPEC_BYTES:
        raise SpecificationError("run specification exceeds byte limit")


def _overlap(first: str, second: str) -> bool:
    # Conservative across supported case-sensitive and case-insensitive hosts.
    a, b = Path(first.casefold()), Path(second.casefold())
    return a == b or a in b.parents or b in a.parents


@dataclass(frozen=True, slots=True)
class GraphTaskSpec:
    key: str
    execution: TaskSpec
    dependencies: tuple[str, ...] = ()
    artifact_inputs: tuple[ArtifactBinding, ...] = ()

    def __post_init__(self) -> None:
        _key(self.key)
        if not isinstance(self.execution, TaskSpec):
            raise SpecificationError("graph task requires a task specification")
        v.unique_tuple(self.dependencies, str, "dependencies")
        v.unique_tuple(self.artifact_inputs, ArtifactBinding, "artifact inputs")
        for dependency in self.dependencies:
            _key(dependency)

    def validate_paths(self) -> None:
        spec = self.execution
        if (
            max(len(spec.artifact_paths), len(spec.checks), len(self.artifact_inputs))
            > MAX_TASK_ITEMS
        ):
            raise SpecificationError("too many task artifacts, checks, or inputs")
        paths = (*spec.artifact_paths, *(binding.input_path for binding in self.artifact_inputs))
        if any(_overlap(a, b) for i, a in enumerate(paths) for b in paths[i + 1 :]):
            raise SpecificationError("artifact output and input paths must be distinct")
        if any(_overlap(path, INPUT_DIRECTORY) for path in spec.artifact_paths):
            raise SpecificationError("artifact outputs cannot target the reserved input area")

    def to_mapping(self) -> dict[str, object]:
        execution = self.execution.to_mapping()
        for name in ("schema_version", "repository", "base_revision"):
            del execution[name]
        return {
            "key": self.key,
            **execution,
            "dependencies": list(self.dependencies),
            "artifact_inputs": [asdict(binding) for binding in self.artifact_inputs],
            "source_mode": "run_base",
        }


@dataclass(frozen=True, slots=True)
class RunSpec:
    """Normalized graph; dependencies supply artifacts, never inherited source edits."""

    goal: str
    repository: Path
    base_revision: str
    client_profile: str
    tasks: tuple[GraphTaskSpec, ...]
    combined_checks: tuple[CheckSpec, ...] = ()
    limits: LimitOverrides = LimitOverrides()
    max_sessions: int | None = None
    requirements: TaskRequirements = field(
        default_factory=lambda: TaskRequirements(needs_write=True)
    )
    schema_version: int = 2
    legacy: TaskSpec | None = None
    client_candidates: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        v.integer(self.schema_version, "schema version")
        if self.schema_version not in (1, 2, 3) or (self.schema_version == 1) != (
            self.legacy is not None
        ):
            raise SpecificationError("unsupported run specification version")
        if self.legacy is not None:
            legacy = self.legacy
            if (
                self.goal,
                self.repository,
                self.base_revision,
                self.client_profile,
                self.tasks,
                self.combined_checks,
                self.limits,
                self.max_sessions,
                self.requirements,
            ) != (
                legacy.brief,
                legacy.repository,
                legacy.base_revision,
                legacy.client_profile,
                (GraphTaskSpec("task", legacy),),
                (),
                legacy.limits,
                None,
                legacy.requirements,
            ):
                raise SpecificationError("legacy graph must preserve its original specification")
        v.text(self.goal, "run goal")
        if not isinstance(self.repository, Path) or not self.repository.is_absolute():
            raise SpecificationError("repository must be an absolute Path")
        v.text(self.base_revision, "base revision")
        if self.base_revision.startswith("-"):
            raise SpecificationError("base revision cannot be a Git option")
        v.text(self.client_profile, "client profile", empty=self.schema_version == 3)
        v.unique_tuple(self.client_candidates, str, "client candidates")
        if self.schema_version != 3 and (
            self.client_candidates
            or (isinstance(self.requirements, TaskRequirements) and self.requirements.usage)
        ):
            raise SpecificationError("routing fields require specification version 3")
        if len(self.client_candidates) > 64:
            raise SpecificationError("too many client candidates")
        for name in self.client_candidates:
            v.text(name, "candidate profile")
        if not isinstance(self.limits, LimitOverrides) or not isinstance(
            self.requirements, TaskRequirements
        ):
            raise SpecificationError("invalid run policy or limits")
        if self.max_sessions is not None:
            v.integer(self.max_sessions, "session limit", minimum=1)
        v.unique_tuple(self.tasks, GraphTaskSpec, "tasks")
        v.unique_tuple(self.combined_checks, CheckSpec, "combined checks")
        if not 1 <= len(self.tasks) <= MAX_TASKS or len(self.combined_checks) > MAX_TASK_ITEMS:
            raise SpecificationError("run task or check count exceeds bounds")
        if len({check.name for check in self.combined_checks}) != len(self.combined_checks):
            raise SpecificationError("combined check names must be unique")
        by_key = {task.key: task for task in self.tasks}
        if len(by_key) != len(self.tasks):
            raise SpecificationError("duplicate task key")
        if sum(len(task.dependencies) for task in self.tasks) > MAX_EDGES:
            raise SpecificationError("run dependency edge limit exceeded")
        for task in self.tasks:
            if self.schema_version != 3 and task.execution.schema_version != 1:
                raise SpecificationError("routing tasks require run specification version 3")
            if self.schema_version in (2, 3):
                task.validate_paths()
            if (task.execution.repository, task.execution.base_revision) != (
                self.repository,
                self.base_revision,
            ):
                raise SpecificationError("tasks must use the recorded run source")
            if task.key in task.dependencies or any(key not in by_key for key in task.dependencies):
                raise SpecificationError("self dependency or unknown dependency")
            for binding in task.artifact_inputs:
                if binding.dependency not in task.dependencies:
                    raise SpecificationError("artifact binding must name a declared dependency")
                if binding.artifact not in by_key[binding.dependency].execution.artifact_paths:
                    raise SpecificationError("artifact binding names an undeclared output")
        self.topological_keys()
        if self.schema_version in (2, 3):
            _bounded_payload(self.to_mapping())

    def topological_keys(self) -> tuple[str, ...]:
        remaining = list(self.tasks)
        ordered: list[str] = []
        while remaining:
            ready = next(
                (task for task in remaining if set(task.dependencies) <= set(ordered)), None
            )
            if ready is None:
                raise SpecificationError("dependency graph contains a cycle")
            ordered.append(ready.key)
            remaining.remove(ready)
        return tuple(ordered)

    @classmethod
    def from_mapping(cls, value: object, *, base_dir: Path) -> "RunSpec":
        try:
            if (
                isinstance(value, Mapping)
                and type(value.get("schema_version")) is int
                and value.get("schema_version") == 1
            ):
                legacy = TaskSpec.from_mapping(value, base_dir=base_dir)
                return cls(
                    legacy.brief,
                    legacy.repository,
                    legacy.base_revision,
                    legacy.client_profile,
                    (GraphTaskSpec("task", legacy),),
                    limits=legacy.limits,
                    requirements=legacy.requirements,
                    schema_version=1,
                    legacy=legacy,
                )
            _bounded_payload(value)
            routing = (
                isinstance(value, Mapping)
                and type(value.get("schema_version")) is int
                and value.get("schema_version") == 3
            )
            data = _object(
                value,
                {
                    "schema_version",
                    "goal",
                    "repository",
                    "base_revision",
                    "client_profile",
                    "limits",
                    "requirements",
                    "tasks",
                    "combined_checks",
                }
                | ({"client_candidates"} if routing else set()),
            )
            if type(data["schema_version"]) is not int or data["schema_version"] not in (2, 3):
                raise SpecificationError("unsupported run specification version")
            tasks, checks = data["tasks"], data.get("combined_checks", [])
            if not isinstance(tasks, list) or not isinstance(checks, list):
                raise SpecificationError("tasks and combined checks must be arrays")
            limits = _object(
                data.get("limits", {}),
                {
                    "max_sessions",
                    "active_seconds_per_task",
                    "transcript_bytes_per_session",
                },
            )
            has_session_limit = "max_sessions" in limits
            max_sessions = limits.pop("max_sessions", None)
            if max_sessions is not None:
                v.integer(max_sessions, "session limit", minimum=1)
            elif has_session_limit:
                raise SpecificationError("session limit cannot be null")
            # Delegate execution defaults/overrides to the strict legacy execution schema.
            template = TaskSpec.from_mapping(
                {
                    "schema_version": 3 if routing else 1,
                    **({"client_candidates": data.get("client_candidates", [])} if routing else {}),
                    "repository": data["repository"],
                    "base_revision": data["base_revision"],
                    "brief": data["goal"],
                    "client_profile": data.get("client_profile", "")
                    if routing
                    else data["client_profile"],
                    "artifact_paths": ["placeholder"],
                    "limits": limits,
                    "requirements": data.get("requirements", {}),
                },
                base_dir=base_dir,
            )
            parsed: list[GraphTaskSpec] = []
            for value_task in tasks:
                task = _object(
                    value_task,
                    {
                        "key",
                        "brief",
                        "dependencies",
                        "artifact_paths",
                        "artifact_rules",
                        "artifact_inputs",
                        "checks",
                        "client_profile",
                        "limits",
                        "requirements",
                        "source_mode",
                    }
                    | ({"client_candidates"} if routing else set()),
                )
                if task.get("source_mode", "run_base") != "run_base":
                    raise SpecificationError(
                        "implicit dependency source inheritance is unsupported"
                    )
                dependencies, inputs = task.get("dependencies", []), task.get("artifact_inputs", [])
                if not isinstance(dependencies, list) or not isinstance(inputs, list):
                    raise SpecificationError("dependencies and artifact inputs must be arrays")
                execution = template.to_mapping() | {
                    "brief": task["brief"],
                    "artifact_paths": task["artifact_paths"],
                    "checks": task.get("checks", []),
                    "artifact_rules": task.get("artifact_rules", []),
                    "client_profile": task.get(
                        "client_profile",
                        "" if routing and "client_candidates" in task else template.client_profile,
                    ),
                    "limits": limits
                    | _object(
                        task.get("limits", {}),
                        set(limits)
                        | {
                            "active_seconds_per_task",
                            "transcript_bytes_per_session",
                        },
                    ),
                    "requirements": {
                        key: option
                        for key, option in asdict(template.requirements).items()
                        if key != "needs_write" and (routing or key != "usage")
                    }
                    | _object(
                        task.get("requirements", {}),
                        set(asdict(template.requirements))
                        - ({"needs_write"} if routing else {"needs_write", "usage"}),
                    ),
                }
                if routing:
                    execution["client_candidates"] = task.get(
                        "client_candidates", list(template.client_candidates)
                    )
                parsed.append(
                    GraphTaskSpec(
                        _key(task["key"]),
                        TaskSpec.from_mapping(execution, base_dir=base_dir),
                        tuple(_key(key) for key in dependencies),
                        tuple(ArtifactBinding.from_mapping(binding) for binding in inputs),
                    )
                )
            assert max_sessions is None or isinstance(max_sessions, int)
            return cls(
                _text(data["goal"]),
                template.repository,
                template.base_revision,
                template.client_profile,
                tuple(parsed),
                tuple(CheckSpec.from_mapping(check) for check in checks),
                template.limits,
                max_sessions,
                template.requirements,
                schema_version=3 if routing else 2,
                client_candidates=template.client_candidates,
            )
        except (KeyError, TypeError, ValueError, RecursionError):
            raise SpecificationError(
                "invalid run specification: check graph, fields, paths, and bounds"
            ) from None

    @classmethod
    def load(cls, path: Path) -> "RunSpec":
        def unique_pairs(pairs: list[tuple[str, object]]) -> dict[str, object]:
            result: dict[str, object] = {}
            for key, value in pairs:
                if key in result:
                    raise SpecificationError("duplicate run specification field")
                result[key] = value
            return result

        try:
            descriptor = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
            with os.fdopen(descriptor, "rb") as stream:
                if not stat.S_ISREG(os.fstat(stream.fileno()).st_mode):
                    raise SpecificationError("run specification must be a regular file")
                raw = stream.read(MAX_SPEC_BYTES + 1)
            if len(raw) > MAX_SPEC_BYTES:
                raise SpecificationError("run specification exceeds byte limit")
            return cls.from_mapping(
                json.loads(raw.decode("utf-8"), object_pairs_hook=unique_pairs),
                base_dir=path.absolute().parent,
            )
        except (UnicodeError, json.JSONDecodeError, RecursionError):
            raise SpecificationError("run specification is not valid bounded UTF-8 JSON") from None

    def to_mapping(self) -> dict[str, object]:
        if self.legacy is not None:
            return self.legacy.to_mapping()
        requirements = asdict(self.requirements)
        del requirements["needs_write"]
        if self.schema_version != 3:
            del requirements["usage"]
        return {
            **(
                {"client_candidates": list(self.client_candidates)}
                if self.schema_version == 3
                else {}
            ),
            "schema_version": self.schema_version,
            "goal": self.goal,
            "repository": str(self.repository),
            "base_revision": self.base_revision,
            "client_profile": self.client_profile,
            "limits": {
                **{
                    key: float(value) if key == "active_seconds_per_task" else value
                    for key, value in asdict(self.limits).items()
                    if value is not None
                },
                **({"max_sessions": self.max_sessions} if self.max_sessions is not None else {}),
            },
            "requirements": requirements,
            "tasks": [task.to_mapping() for task in self.tasks],
            "combined_checks": [
                {
                    **asdict(check),
                    "argv": list(check.argv),
                    "timeout_seconds": float(check.timeout_seconds),
                }
                for check in self.combined_checks
            ],
        }

    def fingerprint(self) -> str:
        return hashlib.sha256(
            json.dumps(
                self.to_mapping(), sort_keys=True, separators=(",", ":"), allow_nan=False
            ).encode()
        ).hexdigest()


@dataclass(frozen=True, slots=True)
class AdmittedSubmission:
    run: Run
    tasks: tuple[Task, ...]
    base_commit: str
    request_id: UUID


def admit_submission(
    spec: RunSpec, config: AppConfig, store: Store, *, request_id: UUID
) -> AdmittedSubmission:
    """Admit exactly once without preparing attempts or launching processes.

    The caller owns the supervisor admission/capacity fence. Git inspection happens
    outside the write transaction; all durable admission evidence commits together.
    An existing request is checked before resolving a possibly moving source ref.
    """
    v.identifier(request_id, "start request id")
    if config.state_dir.resolve() != store.db.paths.root:
        raise ConfigurationError("configuration and store must use the same state directory")
    if store.db.connection.in_transaction:
        raise SpecificationError("admission cannot hold an outer database transaction")
    digest = spec.fingerprint()

    def existing() -> AdmittedSubmission | None:
        row = store.db.connection.execute(
            "SELECT digest FROM start_requests WHERE id=?", (str(request_id),)
        ).fetchone()
        if row is None:
            return None
        if row["digest"] != digest:
            raise SpecificationError("start request identity has different specification content")
        record = store.db.connection.execute(
            "SELECT run_id,base_commit FROM run_submissions WHERE request_id=?", (str(request_id),)
        ).fetchone()
        if record is None:
            raise SpecificationError("start request requires reconciliation")
        task_rows = store.db.connection.execute(
            "SELECT task_id FROM submitted_tasks WHERE run_id=? ORDER BY position",
            (record["run_id"],),
        ).fetchall()
        return AdmittedSubmission(
            store.runs.get(UUID(record["run_id"])),
            tuple(store.tasks.get(UUID(row["task_id"])) for row in task_rows),
            record["base_commit"],
            request_id,
        )

    prior = existing()
    if prior is not None:
        return prior
    selections = select_graph(spec, config)
    snapshot = inspect_repository(spec.repository, spec.base_revision)
    now = datetime.now(UTC)
    limits = spec.limits.apply(config.limits)
    if spec.max_sessions is not None:
        limits = replace(limits, max_sessions=spec.max_sessions)
    run = Run(uuid4(), spec.goal, limits, now)
    with store.db.transaction():
        prior = existing()
        if prior is not None:
            return prior
        if store.db.connection.execute(
            "SELECT 1 FROM runs "
            "WHERE state NOT IN ('succeeded','failed','cancelled','interrupted') "
            "UNION ALL SELECT 1 FROM start_requests WHERE response IS NULL LIMIT 1"
        ).fetchone():
            raise SpecificationError("supervisor already has an unresolved or admitted run")
        response = {
            "version": 1,
            "id": str(request_id),
            "result": {
                "run_id": str(run.id),
                "admitted": True,
                "launched": False,
            },
        }
        store.db.connection.execute(
            "INSERT INTO start_requests(id,digest,response) VALUES (?,?,?)",
            (str(request_id), digest, json.dumps(response)),
        )
        store.runs.add(run)
        tasks = materialize_graph(
            spec, store, run, request_id, snapshot.commit, snapshot.source_dirty, selections, at=now
        )
    return AdmittedSubmission(run, tasks, snapshot.commit, request_id)


def select_graph(spec: RunSpec, config: AppConfig) -> dict[str, Selection]:
    """Shared deterministic selection for explicit admission and goal acceptance."""
    selections: dict[str, Selection] = {}
    for task in spec.tasks:
        selection = select_profile(
            config,
            task.execution.client_profile,
            task.execution.client_candidates,
            task.execution.requirements,
            verify_native=spec.schema_version == 3,
            validator=validate_profile,
        )
        selections[task.key] = selection
    return selections


def materialize_graph(
    spec: RunSpec,
    store: Store,
    run: Run,
    request_id: UUID,
    base_commit: str,
    source_dirty: bool,
    selections: dict[str, Selection],
    *,
    at: datetime,
) -> tuple[Task, ...]:
    """Write a complete validated graph under the caller's admission/acceptance transaction."""
    if not store.db.connection.in_transaction:
        raise SpecificationError("graph materialization requires an atomic owner transaction")
    identifiers = {task.key: uuid4() for task in spec.tasks}
    tasks = tuple(
        Task(
            identifiers[task.key],
            run.id,
            task.execution.brief,
            CompletionCriteria(
                task.execution.artifact_paths, tuple(c.name for c in task.execution.checks)
            ),
            tuple(identifiers[key] for key in task.dependencies),
            specification_digest=task.execution.fingerprint(),
        )
        for task in spec.tasks
    )
    order = spec.topological_keys()
    persist_selections(store, selections)
    store.tasks.add_many(tasks, at=at)
    store.db.connection.execute(
        "INSERT INTO run_submissions VALUES (?,?,?,?,?,?,?,?,?)",
        (
            str(run.id),
            str(request_id),
            1,
            spec.schema_version,
            spec.fingerprint(),
            json.dumps(spec.to_mapping(), allow_nan=False),
            str(spec.repository),
            base_commit,
            int(source_dirty),
        ),
    )
    store.db.connection.executemany(
        "INSERT INTO submitted_tasks VALUES (?,?,?,?,?,?)",
        (
            (
                str(task.id),
                str(run.id),
                entry.key,
                index,
                order.index(entry.key),
                json.dumps(entry.to_mapping(), allow_nan=False),
            )
            for index, (task, entry) in enumerate(zip(tasks, spec.tasks, strict=True))
        ),
    )
    for record_task, entry in zip(tasks, spec.tasks, strict=True):
        selection = selections[entry.key]
        store.db.connection.execute(
            "INSERT INTO client_selections(task_id,payload_version,evidence) VALUES (?,1,?)",
            (str(record_task.id), json.dumps(selection.to_mapping(), allow_nan=False)),
        )
    return tasks


def persist_selections(store: Store, selections: dict[str, Selection]) -> None:
    """Freeze exact profiles alongside selection evidence before review or execution."""
    for profile in {item.profile.id: item.profile for item in selections.values()}.values():
        try:
            saved = store.profiles.get(profile.id)
        except KeyError:
            store.profiles.add(profile)
        else:
            if saved != profile:
                raise ConfigurationError("changed client settings require a new profile ID")
