"""Immutable execution records and acceptance rules, independent of I/O."""

import re
from dataclasses import dataclass, replace
from datetime import datetime
from enum import StrEnum
from pathlib import Path
from uuid import UUID

from . import validation as v
from .states import (
    AttemptState,
    CompletionState,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
    require_attempt_transition,
    require_process_transition,
    require_task_transition,
)


@dataclass(frozen=True, slots=True)
class AttemptRef:
    run_id: UUID
    task_id: UUID
    attempt_id: UUID

    def __post_init__(self) -> None:
        for name in ("run_id", "task_id", "attempt_id"):
            v.identifier(getattr(self, name), name)


class SessionRole(StrEnum):
    PLANNER = "planner"
    WORKER = "worker"
    SYNTHESIS = "synthesis"


class Support(StrEnum):
    SUPPORTED = "supported"
    UNSUPPORTED = "unsupported"
    UNKNOWN = "unknown"


class Capability(StrEnum):
    COMPLETION = "completion"
    LIVE_INPUT = "live_input"
    RESUME = "resume"
    USAGE = "usage"
    FORCED_CLEANUP = "forced_cleanup"


class UnsupportedCapability(ValueError):
    """A required capability is unsupported or unverified."""


@dataclass(frozen=True, slots=True)
class Capabilities:
    completion: Support = Support.UNKNOWN
    live_input: Support = Support.UNKNOWN
    resume: Support = Support.UNKNOWN
    usage: Support = Support.UNKNOWN
    forced_cleanup: Support = Support.UNKNOWN

    def __post_init__(self) -> None:
        for capability in Capability:
            v.enum(getattr(self, capability.value), Support, capability.value)

    def require(self, *required: Capability) -> None:
        for capability in required:
            v.enum(capability, Capability, "capability")
            support = getattr(self, capability.value)
            if support is not Support.SUPPORTED:
                raise UnsupportedCapability(f"{capability.value} is {support.value}")


class SandboxMode(StrEnum):
    READ_ONLY = "read-only"
    WORKSPACE_WRITE = "workspace-write"


class ApprovalPolicy(StrEnum):
    ON_REQUEST = "on-request"
    NEVER = "never"


class CredentialLayout(StrEnum):
    CODEX = "codex"
    CLAUDE = "claude"

    @property
    def directory(self) -> str:
        return f"/home/agent/.{self.value}"


@dataclass(frozen=True, slots=True)
class ContainerSettings:
    """Explicit local runtime; image tags and arbitrary engine flags are forbidden."""

    image: str
    socket: Path
    client_executable: str = "/usr/local/bin/codex"
    credential_volume: str | None = None
    python_executable: str = "/usr/local/bin/python3"
    nested_sandbox: bool = False
    credential_layout: CredentialLayout = CredentialLayout.CODEX

    def __post_init__(self) -> None:
        v.enum(self.credential_layout, CredentialLayout, "credential layout")
        v.boolean(self.nested_sandbox, "nested_sandbox")
        if not self.python_executable.startswith("/") or ".." in self.python_executable.split("/"):
            raise ValueError("container Python must be an absolute guest path")
        if not re.fullmatch(r"sha256:[0-9a-f]{64}", self.image):
            raise ValueError("container image must be an immutable local image ID")
        if not isinstance(self.socket, Path) or not self.socket.is_absolute():
            raise ValueError("container engine socket must be an absolute path")
        if (
            not self.client_executable.startswith("/")
            or "\x00" in self.client_executable
            or ".." in self.client_executable.split("/")
        ):
            raise ValueError("container executable must be an absolute guest path")
        if self.credential_volume is not None and not re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]{0,127}", self.credential_volume
        ):
            raise ValueError("invalid explicit credential volume")


@dataclass(frozen=True, slots=True)
class ClientProfile:
    id: UUID
    name: str
    executable: Path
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
            raise ValueError("invalid container settings")
        v.identifier(self.id, "profile id")
        v.text(self.name, "profile name")
        if not isinstance(self.executable, Path) or not self.executable.is_absolute():
            raise ValueError("executable must be an absolute Path")
        v.text(str(self.executable), "executable")
        v.unique_tuple(self.tested_versions, str, "tested_versions")
        if not self.tested_versions:
            raise ValueError("at least one explicitly tested version is required")
        for version in self.tested_versions:
            v.text(version, "tested version")
        if not isinstance(self.capabilities, Capabilities):
            raise ValueError("capabilities must be Capabilities")
        v.enum(self.sandbox, SandboxMode, "sandbox")
        v.enum(self.approval_policy, ApprovalPolicy, "approval_policy")
        if not isinstance(self.arguments, tuple):
            raise ValueError("arguments must be a tuple")
        for argument in self.arguments:
            v.text(argument, "argument", empty=True)

    def require_version(self, version: str) -> None:
        v.text(version, "client version")
        if version not in self.tested_versions:
            raise ValueError("client version has not been tested by this profile")


@dataclass(frozen=True, slots=True)
class RunLimits:
    max_sessions: int
    active_seconds_per_task: float
    transcript_bytes_per_session: int  # Total retained raw plus escaped display bytes.

    def __post_init__(self) -> None:
        v.integer(self.max_sessions, "max_sessions", minimum=1)
        v.number(self.active_seconds_per_task, "active_seconds_per_task")
        if self.active_seconds_per_task == 0:
            raise ValueError("active_seconds_per_task must be positive")
        v.integer(self.transcript_bytes_per_session, "transcript_bytes_per_session", minimum=0)


@dataclass(frozen=True, slots=True)
class Run:
    id: UUID
    goal: str
    limits: RunLimits
    created_at: datetime
    state: RunState = RunState.PENDING

    def __post_init__(self) -> None:
        v.identifier(self.id, "run id")
        v.text(self.goal, "goal")
        if not isinstance(self.limits, RunLimits):
            raise ValueError("limits must be RunLimits")
        v.utc(self.created_at, "created_at")
        v.enum(self.state, RunState, "run state")


@dataclass(frozen=True, slots=True)
class CompletionCriteria:
    artifact_paths: tuple[str, ...]
    check_names: tuple[str, ...] = ()

    def __post_init__(self) -> None:
        v.unique_tuple(self.artifact_paths, str, "artifact_paths")
        if not self.artifact_paths:
            raise ValueError("at least one expected result artifact is required")
        for path in self.artifact_paths:
            v.relative_path(path, "artifact path")
        v.unique_tuple(self.check_names, str, "check_names")
        for name in self.check_names:
            v.text(name, "check name")


@dataclass(frozen=True, slots=True)
class Task:
    id: UUID
    run_id: UUID
    brief: str
    criteria: CompletionCriteria
    dependencies: tuple[UUID, ...] = ()
    parent_id: UUID | None = None
    state: TaskState = TaskState.PENDING
    specification_digest: str | None = None
    role: SessionRole = SessionRole.WORKER

    def __post_init__(self) -> None:
        v.identifier(self.id, "task id")
        v.identifier(self.run_id, "run id")
        v.text(self.brief, "brief")
        v.enum(self.role, SessionRole, "task role")
        if self.role is not SessionRole.WORKER and self.dependencies:
            raise ValueError("role tasks cannot have worker dependencies")
        if not isinstance(self.criteria, CompletionCriteria):
            raise ValueError("criteria must be CompletionCriteria")
        v.unique_tuple(self.dependencies, UUID, "dependencies")
        if self.id in self.dependencies or self.parent_id == self.id:
            raise ValueError("a task cannot depend on or parent itself")
        if self.parent_id is not None:
            v.identifier(self.parent_id, "parent id")
        v.enum(self.state, TaskState, "task state")
        if self.specification_digest is not None:
            if (
                not isinstance(self.specification_digest, str)
                or len(self.specification_digest) != 64
                or any(c not in "0123456789abcdef" for c in self.specification_digest)
            ):
                raise ValueError("specification digest must be lowercase SHA-256 hex")

    def transition(self, target: TaskState) -> "Task":
        if target is TaskState.SUCCEEDED:
            raise ValueError("use accept_attempt to supply a validated attempt")
        require_task_transition(self.state, target)
        return replace(self, state=target)

    def accept_attempt(self, attempt: "Attempt") -> "Task":
        require_task_transition(self.state, TaskState.SUCCEEDED)
        if (
            attempt.owner.run_id != self.run_id
            or attempt.owner.task_id != self.id
            or attempt.criteria != self.criteria
            or attempt.state is not AttemptState.SUCCEEDED
            or attempt.result is None
        ):
            raise ValueError("task success requires a matching accepted attempt")
        attempt.result.validate_success(self.criteria)
        return replace(self, state=TaskState.SUCCEEDED)


@dataclass(frozen=True, slots=True)
class Workspace:
    id: UUID
    owner: AttemptRef
    path: Path
    base_commit: str | None = None
    branch: str | None = None

    def __post_init__(self) -> None:
        v.identifier(self.id, "workspace id")
        if not isinstance(self.owner, AttemptRef):
            raise ValueError("workspace owner must be AttemptRef")
        if not isinstance(self.path, Path) or not self.path.is_absolute():
            raise ValueError("workspace path must be absolute")
        v.text(str(self.path), "workspace path")
        if (self.base_commit is None) != (self.branch is None):
            raise ValueError("Git workspaces require both a base commit and branch")
        if self.base_commit is not None:
            v.text(self.base_commit, "base commit")
            if len(self.base_commit) not in (40, 64) or any(
                char not in "0123456789abcdef" for char in self.base_commit
            ):
                raise ValueError("base commit must be a full lowercase Git object ID")
            v.text(self.branch, "branch")


@dataclass(frozen=True, slots=True)
class ProcessIdentity:
    """Recorded identity, not authorization to signal a PID without live verification."""

    pid: int
    group_id: int
    os_session_id: int
    start_token: str
    host_id: str | None = None
    boot_id: str | None = None
    process_start: str | None = None
    anchor_start: str | None = None

    def __post_init__(self) -> None:
        for name in ("pid", "group_id", "os_session_id"):
            v.integer(getattr(self, name), name, minimum=1)
        v.text(self.start_token, "process start token")
        for name in ("host_id", "boot_id", "process_start", "anchor_start"):
            value = getattr(self, name)
            if value is not None:
                v.text(value, name)


@dataclass(frozen=True, slots=True)
class TerminalSize:
    rows: int = 24
    columns: int = 80

    def __post_init__(self) -> None:
        for name in ("rows", "columns"):
            value = getattr(self, name)
            v.integer(value, name, minimum=1)
            if value > 65535:
                raise ValueError("terminal size exceeds the OS representation")


@dataclass(frozen=True, slots=True)
class Session:
    id: UUID
    owner: AttemptRef
    size: TerminalSize = TerminalSize()
    state: ProcessState = ProcessState.CREATED
    process: ProcessIdentity | None = None
    exit_code: int | None = None
    client_session_id: str | None = None

    def __post_init__(self) -> None:
        v.identifier(self.id, "session id")
        if not isinstance(self.owner, AttemptRef) or not isinstance(self.size, TerminalSize):
            raise ValueError("invalid session owner or terminal size")
        v.enum(self.state, ProcessState, "process state")
        if self.process is not None and not isinstance(self.process, ProcessIdentity):
            raise ValueError("process must be ProcessIdentity")
        if self.state is ProcessState.RUNNING and self.process is None:
            raise ValueError("a running process requires its identity")
        validate_exit(self.state, self.exit_code)
        if self.client_session_id is not None:
            v.text(self.client_session_id, "client session id")

    def transition(
        self,
        target: ProcessState,
        *,
        process: ProcessIdentity | None = None,
        exit_code: int | None = None,
    ) -> "Session":
        require_process_transition(self.state, target)
        return replace(self, state=target, process=process or self.process, exit_code=exit_code)


def validate_exit(state: ProcessState, exit_code: int | None) -> None:
    if exit_code is not None:
        v.integer(exit_code, "exit_code")
    if (state is ProcessState.EXITED) != (exit_code is not None):
        raise ValueError("an exit code is required exactly when process state is exited")


@dataclass(frozen=True, slots=True)
class Artifact:
    id: UUID
    owner: AttemptRef
    path: str
    verified: bool = False

    def __post_init__(self) -> None:
        v.identifier(self.id, "artifact id")
        if not isinstance(self.owner, AttemptRef):
            raise ValueError("artifact owner must be AttemptRef")
        v.relative_path(self.path, "artifact path")
        v.boolean(self.verified, "verified")


class CheckStatus(StrEnum):
    PASSED = "passed"
    FAILED = "failed"
    UNKNOWN = "unknown"
    TIMED_OUT = "timed_out"
    SKIPPED = "skipped"


@dataclass(frozen=True, slots=True)
class CheckResult:
    name: str
    status: CheckStatus
    exit_code: int | None = None
    expected_exit_code: int = 0

    def __post_init__(self) -> None:
        v.text(self.name, "check name")
        v.enum(self.status, CheckStatus, "check status")
        if self.exit_code is not None:
            v.integer(self.exit_code, "check exit code")
        v.integer(self.expected_exit_code, "expected exit code", minimum=0)
        if self.expected_exit_code > 255:
            raise ValueError("expected exit code must be between 0 and 255")
        if self.status is CheckStatus.PASSED and self.exit_code not in (
            None,
            self.expected_exit_code,
        ):
            raise ValueError("a passed check must match its expected exit code")


@dataclass(frozen=True, slots=True)
class Failure:
    code: str
    message: str
    effects_uncertain: bool = True

    def __post_init__(self) -> None:
        v.text(self.code, "failure code")
        v.text(self.message, "failure message")
        v.boolean(self.effects_uncertain, "effects_uncertain")


@dataclass(frozen=True, slots=True)
class Usage:
    input_tokens: int | None = None
    output_tokens: int | None = None
    cached_input_tokens: int | None = None
    cache_write_input_tokens: int | None = None
    reasoning_output_tokens: int | None = None

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            value = getattr(self, name)
            if value is not None:
                v.integer(value, name, minimum=0)


@dataclass(frozen=True, slots=True)
class AttemptResult:
    """Observations; collect_result returning this record does not imply success."""

    owner: AttemptRef
    submission: SubmissionState
    completion: CompletionState
    process_state: ProcessState
    exit_code: int | None = None
    requires_process_exit: bool = True
    artifacts: tuple[Artifact, ...] = ()
    checks: tuple[CheckResult, ...] = ()
    usage: Usage = Usage()
    failure: Failure | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.owner, AttemptRef):
            raise ValueError("result owner must be AttemptRef")
        v.enum(self.submission, SubmissionState, "submission")
        v.enum(self.completion, CompletionState, "completion")
        v.enum(self.process_state, ProcessState, "process state")
        validate_exit(self.process_state, self.exit_code)
        v.boolean(self.requires_process_exit, "requires_process_exit")
        v.unique_tuple(self.artifacts, Artifact, "artifacts")
        v.unique_tuple(self.checks, CheckResult, "checks")
        if any(artifact.owner != self.owner for artifact in self.artifacts):
            raise ValueError("result artifacts must belong to this attempt")
        if len({a.id for a in self.artifacts}) != len(self.artifacts) or len(
            {a.path for a in self.artifacts}
        ) != len(self.artifacts):
            raise ValueError("result artifacts must have unique IDs and paths")
        if len({check.name for check in self.checks}) != len(self.checks):
            raise ValueError("result check names must be unique")
        if not isinstance(self.usage, Usage) or (
            self.failure is not None and not isinstance(self.failure, Failure)
        ):
            raise ValueError("invalid usage or failure record")

    def validate_success(self, criteria: CompletionCriteria) -> None:
        if not isinstance(criteria, CompletionCriteria):
            raise ValueError("criteria must be CompletionCriteria")
        if (
            self.submission is not SubmissionState.SUBMITTED
            or self.completion is not CompletionState.CONFIRMED
        ):
            raise ValueError("success requires confirmed submission and completion")
        if self.failure is not None:
            raise ValueError("success cannot include a failure")
        if self.requires_process_exit and self.process_state is not ProcessState.EXITED:
            raise ValueError("this execution mode requires process exit")
        if self.process_state not in (ProcessState.RUNNING, ProcessState.EXITED) or (
            self.process_state is ProcessState.EXITED and self.exit_code != 0
        ):
            raise ValueError("process state does not support success")
        verified = {artifact.path for artifact in self.artifacts if artifact.verified}
        if not set(criteria.artifact_paths) <= verified:
            raise ValueError("required artifacts are missing or unverified")
        if not set(criteria.check_names) <= {check.name for check in self.checks} or any(
            check.status is not CheckStatus.PASSED for check in self.checks
        ):
            raise ValueError("required checks are missing or checks did not pass")


@dataclass(frozen=True, slots=True)
class Attempt:
    owner: AttemptRef
    profile_id: UUID
    workspace_id: UUID
    criteria: CompletionCriteria
    state: AttemptState = AttemptState.PENDING
    submission: SubmissionState = SubmissionState.NOT_SUBMITTED
    completion: CompletionState = CompletionState.NOT_OBSERVED
    result: AttemptResult | None = None
    pending_input_id: UUID | None = None
    resume_state: AttemptState | None = None

    def __post_init__(self) -> None:
        if not isinstance(self.owner, AttemptRef) or not isinstance(
            self.criteria, CompletionCriteria
        ):
            raise ValueError("invalid attempt ownership or criteria")
        v.identifier(self.profile_id, "profile id")
        v.identifier(self.workspace_id, "workspace id")
        v.enum(self.state, AttemptState, "attempt state")
        v.enum(self.submission, SubmissionState, "submission")
        v.enum(self.completion, CompletionState, "completion")
        if self.pending_input_id is not None:
            v.identifier(self.pending_input_id, "pending input id")
        if (self.state is AttemptState.WAITING_FOR_INPUT) != (self.pending_input_id is not None):
            raise ValueError("waiting attempts require exactly one pending input ID")
        if self.state is AttemptState.WAITING_FOR_INPUT:
            v.enum(self.resume_state, AttemptState, "resume state")
            if self.resume_state not in (AttemptState.STARTING, AttemptState.RUNNING):
                raise ValueError("input waits must preserve their startup/running origin")
        elif self.resume_state is not None:
            raise ValueError("only waiting attempts can have a resume state")
        if self.result is not None:
            if not isinstance(self.result, AttemptResult) or self.result.owner != self.owner:
                raise ValueError("result must belong to this attempt")
        if self.state is AttemptState.SUCCEEDED:
            if self.result is None:
                raise ValueError("success requires an accepted result")
            self.result.validate_success(self.criteria)
            if (self.submission, self.completion) != (
                self.result.submission,
                self.result.completion,
            ):
                raise ValueError("attempt and accepted result observations disagree")

    def transition(self, target: AttemptState) -> "Attempt":
        if target in (AttemptState.SUCCEEDED, AttemptState.WAITING_FOR_INPUT):
            raise ValueError("use accept_result or wait_for_input to supply the required evidence")
        if self.state is AttemptState.WAITING_FOR_INPUT and target in (
            AttemptState.STARTING,
            AttemptState.RUNNING,
        ):
            raise ValueError("use resume to supply a matching input resolution")
        require_attempt_transition(self.state, target)
        return replace(self, state=target, pending_input_id=None, resume_state=None)

    def accept_result(self, result: AttemptResult) -> "Attempt":
        require_attempt_transition(self.state, AttemptState.SUCCEEDED)
        result.validate_success(self.criteria)
        return replace(
            self,
            state=AttemptState.SUCCEEDED,
            result=result,
            submission=result.submission,
            completion=result.completion,
        )

    def wait_for_input(self, request: "InputRequest") -> "Attempt":
        require_attempt_transition(self.state, AttemptState.WAITING_FOR_INPUT)
        if request.owner != self.owner or request.status is not InputStatus.PENDING:
            raise ValueError("input request must be pending for this attempt")
        return replace(
            self,
            state=AttemptState.WAITING_FOR_INPUT,
            pending_input_id=request.id,
            resume_state=self.state,
        )

    def resume(self, request: "InputRequest") -> "Attempt":
        if self.resume_state is None:
            raise ValueError("attempt is not waiting for input")
        require_attempt_transition(self.state, self.resume_state)
        if (
            request.owner != self.owner
            or request.id != self.pending_input_id
            or request.status is not InputStatus.RESPONDED
        ):
            raise ValueError("input resolution is stale, pending, or not a response")
        return replace(self, state=self.resume_state, pending_input_id=None, resume_state=None)


class InputKind(StrEnum):
    CLARIFICATION = "clarification"
    APPROVAL = "approval"
    UNKNOWN = "unknown"


class InputStatus(StrEnum):
    PENDING = "pending"
    RESPONDED = "responded"
    DECLINED = "declined"
    CANCELLED = "cancelled"


@dataclass(frozen=True, slots=True)
class InputRequest:
    """Persistable request metadata; never contains the user's response text.

    Claim/resolve return new records. Storage must make updates transactional to
    enforce a single owner across callers; these value methods do not provide a lock.
    """

    id: UUID
    owner: AttemptRef
    kind: InputKind
    prompt: str
    created_at: datetime
    confirmed: bool = False
    status: InputStatus = InputStatus.PENDING
    input_owner_id: UUID | None = None
    resolved_at: datetime | None = None

    def __post_init__(self) -> None:
        v.identifier(self.id, "input request id")
        if not isinstance(self.owner, AttemptRef):
            raise ValueError("input request owner must be AttemptRef")
        v.enum(self.kind, InputKind, "input kind")
        v.enum(self.status, InputStatus, "input status")
        v.text(self.prompt, "input prompt")
        v.utc(self.created_at, "created_at")
        v.boolean(self.confirmed, "confirmed")
        if self.kind is InputKind.UNKNOWN and self.confirmed:
            raise ValueError("unknown input cannot be a confirmed wait")
        if self.input_owner_id is not None:
            v.identifier(self.input_owner_id, "input owner id")
        if self.resolved_at is not None:
            v.utc(self.resolved_at, "resolved_at")
        if self.status is InputStatus.PENDING:
            if self.resolved_at is not None:
                raise ValueError("pending input cannot have a resolution time")
        elif self.resolved_at is None or self.input_owner_id is None:
            raise ValueError("resolved input requires an owner and resolution time")

    def claim(self, owner_id: UUID) -> "InputRequest":
        v.identifier(owner_id, "input owner id")
        if self.status is not InputStatus.PENDING or self.input_owner_id is not None:
            raise ValueError("input request is already owned or resolved")
        return replace(self, input_owner_id=owner_id)

    def resolve(
        self, request_id: UUID, owner_id: UUID, status: InputStatus, at: datetime
    ) -> "InputRequest":
        if (
            request_id != self.id
            or self.status is not InputStatus.PENDING
            or owner_id != self.input_owner_id
            or self.input_owner_id is None
        ):
            raise ValueError("stale, duplicate, or unowned input response")
        v.enum(status, InputStatus, "resolution status")
        if status is InputStatus.PENDING:
            raise ValueError("resolution must be terminal")
        return replace(self, status=status, resolved_at=at)
