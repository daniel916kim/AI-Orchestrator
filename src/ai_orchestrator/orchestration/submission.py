"""Strict single-task specifications and durable preparation, without launching clients."""

import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.codex_profile import (
    FINAL_MESSAGE_FILENAME,
    MAX_PROMPT_BYTES,
    CodexRequirements,
    validate_profile,
)
from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import (
    Attempt,
    AttemptRef,
    ClientProfile,
    CompletionCriteria,
    Run,
    RunLimits,
    Session,
    Task,
    TerminalSize,
    Workspace,
)
from ai_orchestrator.domain.states import TaskState
from ai_orchestrator.storage.repositories import Store

from .workspaces import (
    create_workspace,
    inspect_repository,
    instruction_files,
    write_private_json,
)

MAX_SPEC_BYTES = 128 * 1024
FINAL_MESSAGE = FINAL_MESSAGE_FILENAME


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


@dataclass(frozen=True, slots=True)
class TaskSpec:
    repository: Path
    base_revision: str
    brief: str
    artifact_paths: tuple[str, ...]
    client_profile: str
    checks: tuple[CheckSpec, ...] = ()
    limits: LimitOverrides = LimitOverrides()
    requirements: CodexRequirements = field(
        default_factory=lambda: CodexRequirements(needs_write=True)
    )
    schema_version: int = 1

    def __post_init__(self) -> None:
        v.integer(self.schema_version, "schema version")
        if self.schema_version != 1:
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
        v.text(self.client_profile, "client profile")
        v.unique_tuple(self.checks, CheckSpec, "checks")
        CompletionCriteria(self.artifact_paths, tuple(check.name for check in self.checks))
        for reference in self.artifact_paths:
            _file_reference(reference)
        if not isinstance(self.limits, LimitOverrides) or not isinstance(
            self.requirements, CodexRequirements
        ):
            raise SpecificationError("invalid execution requirements or limits")
        if not self.requirements.needs_write:
            raise SpecificationError("editing specifications must request a writable profile")

    @classmethod
    def from_mapping(cls, value: object, *, base_dir: Path) -> "TaskSpec":
        try:
            data = _object(
                value,
                {
                    "schema_version",
                    "repository",
                    "base_revision",
                    "brief",
                    "artifact_paths",
                    "client_profile",
                    "checks",
                    "limits",
                    "requirements",
                },
            )
            artifacts, checks = data["artifact_paths"], data.get("checks", [])
            if not isinstance(artifacts, list) or not isinstance(checks, list):
                raise SpecificationError("artifacts and checks must be arrays")
            requirements = _object(
                data.get("requirements", {}),
                {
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
                _text(data["client_profile"]),
                tuple(CheckSpec.from_mapping(check) for check in checks),
                LimitOverrides(active, cap),
                CodexRequirements(needs_write=True, **options),
                version,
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
            with path.open("rb") as stream:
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
        return {
            "schema_version": self.schema_version,
            "repository": str(self.repository),
            "base_revision": self.base_revision,
            "brief": self.brief,
            "artifact_paths": list(self.artifact_paths),
            "client_profile": self.client_profile,
            "checks": [{**asdict(check), "argv": list(check.argv)} for check in self.checks],
            "limits": {
                key: value for key, value in asdict(self.limits).items() if value is not None
            },
            "requirements": requirements,
        }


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


def focused_brief(spec: TaskSpec, workspace: Workspace, instructions: tuple[str, ...]) -> str:
    sections = [
        "Task goal:\n" + spec.brief,
        f"Workspace: {workspace.path}\nRecorded committed base: {workspace.base_commit}\n"
        "Source uncommitted changes are excluded; work only in this isolated workspace.",
        "Required output files (relative to workspace):\n" + json.dumps(spec.artifact_paths),
        "Declared validation checks (do not replace these with generated commands):\n"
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


def prepare_submission(spec: TaskSpec, config: AppConfig, store: Store) -> PreparedSubmission:
    """Prepare files and persist one fresh attempt atomically; launch no client/checks.

    The future supervisor must hold its capacity/ownership lock before calling.
    Startup/version checks are repeated by the execution gate immediately before
    a later launch. Orphaned filesystem setup is not a dispatch queue.
    """
    if config.state_dir.resolve() != store.db.paths.root:
        raise ConfigurationError("configuration and store must use the same state directory")
    if store.db.connection.in_transaction:
        raise SpecificationError("workspace preparation cannot hold an outer database transaction")
    profile = config.select_client(spec.client_profile, needs_write=True)
    validate_profile(profile, spec.requirements)
    try:
        existing = store.profiles.get(profile.id)
    except KeyError:
        existing = None
    if existing is not None and existing != profile:
        raise ConfigurationError("changed client settings require a new profile ID")
    snapshot = inspect_repository(spec.repository, spec.base_revision)
    now = datetime.now(UTC)
    run = Run(uuid4(), spec.brief, spec.limits.apply(config.limits), now)
    owner = AttemptRef(run.id, uuid4(), uuid4())
    setup = create_workspace(store.db.paths, snapshot, owner, uuid4())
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
        prompt = focused_brief(spec, setup.workspace, instruction_files(setup.workspace.path))
        task = Task(
            owner.task_id,
            run.id,
            prompt,
            CompletionCriteria(spec.artifact_paths, tuple(check.name for check in spec.checks)),
        )
        attempt = Attempt(owner, profile.id, setup.workspace.id, task.criteria)
        session = Session(uuid4(), owner, TerminalSize(24, 80))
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
            store.runs.add(run)
            store.tasks.add_many((task,), at=now)
            store.attempts.create(attempt, setup.workspace, session, at=now)
            task = store.tasks.transition(task, TaskState.READY, at=now)
        return PreparedSubmission(
            run, task, attempt, setup.workspace, session, profile, setup.metadata, warnings
        )
    except BaseException:
        setup.fail()
        raise
