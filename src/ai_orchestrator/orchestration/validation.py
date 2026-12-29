"""Independent, once-only artifact/check validation and transactional task acceptance."""

import asyncio
import threading
import time
from collections.abc import Iterator
from dataclasses import asdict, dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from ai_orchestrator.adapters.registry import registration
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    CheckObserved,
    CleanupObserved,
    Event,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    Observation,
    ValidationFinished,
    ValidationStarted,
)
from ai_orchestrator.domain.models import (
    Artifact,
    AttemptRef,
    AttemptResult,
    CheckResult,
    CheckStatus,
    Failure,
)
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
)
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.paths import require_private
from ai_orchestrator.storage.repositories import Store

from .artifacts import FileEvidence, verify_file
from .checks import CheckExecution, CheckRunner, native_checks
from .review import capture_changes
from .submission import TaskSpec
from .workspaces import write_private_json


class ValidationError(RuntimeError):
    """Validation cannot safely proceed or its finalization needs reconciliation."""


@dataclass(frozen=True, slots=True)
class ValidationOptions:
    max_file_bytes: int = 16 * 1024 * 1024
    max_patch_bytes: int = 8 * 1024 * 1024
    max_inventory_files: int = 4096
    check_output_bytes: int = 1024 * 1024

    def __post_init__(self) -> None:
        for name in self.__dataclass_fields__:
            v.integer(getattr(self, name), name, minimum=1)


@dataclass(frozen=True, slots=True)
class ValidationReport:
    validation_id: UUID
    report_path: Path
    accepted: bool
    result: AttemptResult


def _events(store: Store, owner: AttemptRef) -> Iterator[Event]:
    cursor = 0
    for _ in range(256):
        page = store.events.list(
            owner.run_id, attempt_id=owner.attempt_id, after_id=cursor, limit=128
        )
        if not page:
            return
        for event in page:
            cursor = event.id
            yield event
    raise ValidationError("attempt history exceeds the validation inspection limit")


def _engine(
    store: Store,
    owner: AttemptRef,
    payload: ValidationStarted
    | ValidationFinished
    | CheckObserved
    | CleanupObserved
    | ExecutionTimingObserved,
    session_id: UUID | None = None,
) -> None:
    store.events.append(
        Observation(
            EventScope.for_attempt(owner, session_id),
            payload,
            datetime.now(UTC),
            EventSource.ENGINE,
        )
    )


class ResultValidator:
    """No check retries. Cancellation stops the worker/check before returning.

    The runner injection is a trusted implementation dependency, not task input.
    The production default permits only verified read-only, no-fork checks.
    """

    def __init__(
        self,
        store: Store,
        *,
        options: ValidationOptions | None = None,
        runner: CheckRunner | None = None,
    ) -> None:
        self.store = store
        self.options = options or ValidationOptions()
        self.runner = runner

    async def validate(self, owner: AttemptRef) -> ValidationReport:
        from ai_orchestrator.storage.recovery import RecoveryRepository

        if RecoveryRepository(self.store.db).has_holds():
            raise ValidationError("durable recovery holds block project checks")
        if self.store.db.connection.in_transaction:
            raise ValidationError("validation cannot run inside an outer transaction")
        cancel = threading.Event()
        worker = asyncio.create_task(asyncio.to_thread(self._validate, owner, cancel))
        try:
            return await asyncio.shield(worker)
        except asyncio.CancelledError:
            cancel.set()
            try:
                await asyncio.shield(worker)
            finally:
                raise

    def _validate(self, owner: AttemptRef, cancel: threading.Event) -> ValidationReport:
        with Database(self.store.db.state_dir) as database:
            store = Store(database)
            with database.transaction():
                attempt = store.attempts.get(owner.attempt_id)
                if attempt.owner != owner or attempt.result is None:
                    raise ValidationError(
                        "validation requires collected execution evidence for this owner"
                    )
                task = store.tasks.get(owner.task_id)
                if task.role.value != "worker":
                    raise ValidationError(
                        "role artifacts require role validation; patch capture forbidden"
                    )
                run = store.runs.get(owner.run_id)
                workspace = store.workspaces.get(attempt.workspace_id)
                row = database.connection.execute(
                    "SELECT id FROM sessions WHERE attempt_id=?", (str(owner.attempt_id),)
                ).fetchone()
                if row is None:
                    raise ValidationError("attempt session is missing")
                session = store.sessions.get(UUID(row["id"]))
                history = tuple(_events(store, owner))
                finished = [e.payload for e in history if isinstance(e.payload, ValidationFinished)]
                if finished:
                    last = finished[-1]
                    if last.accepted != (attempt.state is AttemptState.SUCCEEDED):
                        raise ValidationError("validation acceptance metadata is inconsistent")
                    return ValidationReport(
                        last.validation_id,
                        database.paths.resolve(last.report_path),
                        last.accepted,
                        attempt.result,
                    )
                if attempt.state is AttemptState.SUCCEEDED or attempt.result.artifacts:
                    raise ValidationError(
                        "existing acceptance/artifact evidence requires explicit reconciliation"
                    )
                if any(isinstance(e.payload, ValidationStarted) for e in history):
                    raise ValidationError(
                        "validation already started; explicit reconciliation is required"
                    )
                graph = database.connection.execute(
                    "SELECT owner_id,cancelled,ownership_lost FROM coordinators WHERE run_id=?",
                    (str(owner.run_id),),
                ).fetchone()
                if graph is not None:
                    if graph["cancelled"] or graph["ownership_lost"]:
                        raise ValidationError("graph validation is fenced")
                    if not database.connection.execute(
                        "SELECT 1 FROM coordinator_work w JOIN dispatch_reservations d "
                        "ON d.id=w.dispatch_id WHERE d.attempt_id=? AND w.kind='validation' "
                        "AND w.released=0",
                        (str(owner.attempt_id),),
                    ).fetchone():
                        raise ValidationError("graph validation requires a worker reservation")
                elif (
                    database.connection.execute(
                        "SELECT 1 FROM sessions WHERE state IN ('running','starting') LIMIT 1"
                    ).fetchone()
                    or database.connection.execute(
                        "SELECT 1 FROM events s WHERE s.kind='validation_started' AND NOT EXISTS "
                        "(SELECT 1 FROM events f WHERE f.attempt_id=s.attempt_id "
                        "AND f.kind='validation_finished') LIMIT 1"
                    ).fetchone()
                ):
                    raise ValidationError("execution or another validation is still active")
                validation_id = uuid4()
                report_reference = f"validations/{owner.attempt_id}/{validation_id}/report.json"
                _engine(store, owner, ValidationStarted(validation_id, report_reference))
            # No write transaction is held during filesystem reads, checks, or Git.
            directory = database.paths.directory(f"validations/{owner.attempt_id}/{validation_id}")
            report_path = directory / "report.json"
            root = workspace.path
            if (
                root.is_symlink()
                or not root.resolve().is_relative_to(database.paths.root)
                or root.resolve() == database.paths.root
            ):
                raise ValidationError("workspace is no longer an owned directory")
            require_private(root, directory=True)
            original = attempt.result
            failure = original.failure
            prior_seconds = next(
                (
                    e.payload.active_seconds
                    for e in reversed(history)
                    if isinstance(e.payload, ExecutionTimingObserved) and e.payload.stopped
                ),
                None,
            )
            clean = next(
                (
                    e.payload.confirmed
                    for e in reversed(history)
                    if isinstance(e.payload, CleanupObserved)
                ),
                False,
            )
            eligible = (
                failure is None
                and attempt.state is AttemptState.RUNNING
                and task.state is TaskState.RUNNING
                and run.state is RunState.RUNNING
                and original.submission is SubmissionState.SUBMITTED
                and original.completion is CompletionState.CONFIRMED
                and original.process_state is ProcessState.EXITED
                and original.exit_code == 0
                and session.state is ProcessState.EXITED
                and session.exit_code == 0
                and session.process is not None
                and clean
                and prior_seconds is not None
            )
            if not eligible:
                failure = failure or Failure(
                    "execution_not_acceptable",
                    "Completion, process, timing, or cleanup evidence is insufficient.",
                )
            started = time.monotonic()
            deadline = started + (
                max(0, run.limits.active_seconds_per_task - prior_seconds)
                if prior_seconds is not None
                else 0
            )
            specification: TaskSpec | None = None
            try:
                metadata = root.parent / "metadata"
                require_private(metadata, directory=True)
                if (metadata / "spec.json").is_symlink():
                    raise ValueError("specification cannot be a symlink")
                loaded = TaskSpec.load(metadata / "spec.json")
                if (
                    task.specification_digest is None
                    or loaded.fingerprint() != task.specification_digest
                    or loaded.artifact_paths != task.criteria.artifact_paths
                    or tuple(check.name for check in loaded.checks) != task.criteria.check_names
                ):
                    raise ValueError("specification changed after authorization")
                specification = loaded
                if graph is not None:
                    effective = loaded.limits.apply(run.limits)
                    deadline = started + (
                        max(0, effective.active_seconds_per_task - prior_seconds)
                        if prior_seconds is not None
                        else 0
                    )
            except (OSError, ValueError):
                eligible = False
                failure = failure or Failure(
                    "specification_changed",
                    "An unchanged, controller-bound specification is required.",
                    False,
                )
            rules = (
                {rule.path: rule for rule in specification.artifact_rules} if specification else {}
            )
            files: dict[str, FileEvidence] = {}
            artifact_rows: list[dict[str, object]] = []
            identities: set[tuple[int, int]] = set()
            for reference in task.criteria.artifact_paths:
                evidence, reason = None, None
                if eligible:
                    try:
                        evidence = verify_file(
                            root,
                            reference,
                            rules.get(reference),
                            cancel,
                            deadline,
                            self.options.max_file_bytes,
                        )
                        identity = (evidence.device, evidence.inode)
                        if identity in identities:
                            raise ValueError("declared artifacts alias the same file")
                        identities.add(identity)
                        files[reference] = evidence
                    except (OSError, ValueError, TimeoutError):
                        evidence, reason = None, "missing_unsafe_or_invalid_artifact"
                        failure = failure or Failure(
                            "artifact_invalid",
                            "An expected artifact failed independent verification.",
                            False,
                        )
                else:
                    reason = "execution_or_specification_not_acceptable"
                artifact_rows.append(
                    {
                        "path": reference,
                        "verified": evidence is not None,
                        "evidence": asdict(evidence) if evidence else None,
                        "reason": reason,
                    }
                )
            final: FileEvidence | None = None
            final_filename = registration(
                store.profiles.get(attempt.profile_id)
            ).final_message_filename
            if eligible and failure is None and final_filename is not None:
                try:
                    final = verify_file(root, final_filename, None, cancel, deadline, 1024 * 1024)
                except (OSError, ValueError, TimeoutError):
                    failure = Failure(
                        "final_message_invalid",
                        "The final-message file is missing or unsafe.",
                        False,
                    )
            check_rows: list[dict[str, object]] = []
            outcomes: list[CheckResult] = []
            cleanup_uncertain = False
            runner = self.runner or native_checks(output_cap=self.options.check_output_bytes)
            specs = {check.name: check for check in specification.checks} if specification else {}
            for index, name in enumerate(task.criteria.check_names):
                check = specs.get(name)
                if (
                    check is None
                    or failure is not None
                    or cancel.is_set()
                    or time.monotonic() >= deadline
                ):
                    execution = CheckExecution(
                        CheckResult(
                            name,
                            CheckStatus.SKIPPED,
                            expected_exit_code=check.expected_exit_code if check else 0,
                        ),
                        True,
                        reason="validation_blocked_cancelled_or_expired",
                    )
                else:
                    try:
                        execution = runner.run(
                            check,
                            root,
                            directory / f"check-{index}",
                            cancel,
                            deadline - time.monotonic(),
                        )
                        if (
                            execution.result.name != name
                            or execution.result.expected_exit_code != check.expected_exit_code
                            or (
                                execution.result.status is CheckStatus.PASSED
                                and execution.result.exit_code != check.expected_exit_code
                            )
                        ):
                            raise ValueError("runner changed the authorized check")
                    except Exception:
                        execution = CheckExecution(
                            CheckResult(
                                name,
                                CheckStatus.UNKNOWN,
                                expected_exit_code=check.expected_exit_code,
                            ),
                            False,
                            reason="check_runner_error",
                        )
                if execution.result.status is not CheckStatus.PASSED:
                    failure = failure or Failure(
                        "check_failed",
                        "A declared check failed, timed out, was blocked, or was skipped.",
                        False,
                    )
                cleanup_uncertain = cleanup_uncertain or not execution.cleanup_confirmed
                output = None
                if execution.output is not None:
                    if not execution.output.resolve().is_relative_to(directory.resolve()):
                        raise ValidationError("runner output reference escaped validation metadata")
                    output = str(execution.output.relative_to(database.paths.root))
                _engine(
                    store,
                    owner,
                    CheckObserved(execution.result, output, execution.cleanup_confirmed),
                )
                outcomes.append(execution.result)
                check_rows.append(
                    {
                        "argv": list(check.argv) if check else None,
                        "cwd": check.cwd if check else None,
                        "timeout_seconds": check.timeout_seconds if check else None,
                        "resolved_executable": str(execution.resolved_executable)
                        if execution.resolved_executable
                        else None,
                        "result": asdict(execution.result),
                        "output": output,
                        "truncated": execution.truncated,
                        "reason": execution.reason,
                        "cleanup_confirmed": execution.cleanup_confirmed,
                    }
                )
            # Checks cannot bless changed outputs, including accidental runner mutations.
            if eligible:
                for reference, before in tuple(files.items()):
                    try:
                        if (
                            verify_file(
                                root,
                                reference,
                                rules.get(reference),
                                cancel,
                                deadline,
                                self.options.max_file_bytes,
                            )
                            != before
                        ):
                            raise ValueError("artifact changed after checks")
                    except (OSError, ValueError, TimeoutError):
                        del files[reference]
                        failure = failure or Failure(
                            "artifact_changed",
                            "An artifact changed or became invalid during validation.",
                            False,
                        )
            if final is not None:
                assert final_filename is not None
                try:
                    if (
                        verify_file(root, final_filename, None, cancel, deadline, 1024 * 1024)
                        != final
                    ):
                        raise ValueError("final message changed")
                except (OSError, ValueError, TimeoutError):
                    final = None
                    failure = failure or Failure(
                        "final_message_changed",
                        "The final-message file changed during validation.",
                        False,
                    )
            review: dict[str, object] = {"complete": False, "reason": "specification_unavailable"}
            if specification is not None:
                review = capture_changes(
                    workspace,
                    specification.repository,
                    directory,
                    cancel,
                    deadline,
                    patch_limit=self.options.max_patch_bytes,
                    file_limit=self.options.max_file_bytes,
                    count_limit=self.options.max_inventory_files,
                    portable=store.profiles.get(attempt.profile_id).container is not None,
                    complete_bundle=graph is not None,
                )
                if not review.get("complete"):
                    failure = failure or Failure(
                        "review_incomplete",
                        "A complete bounded review snapshot could not be captured.",
                        False,
                    )
                cleanup_uncertain = cleanup_uncertain or review.get("cleanup_confirmed") is False
            if cancel.is_set():
                failure = Failure(
                    "validation_cancelled",
                    "Validation was cancelled; checks will not be resent.",
                    False,
                )
            elif time.monotonic() >= deadline:
                failure = failure or Failure(
                    "validation_deadline", "The remaining active-time budget was exhausted.", False
                )
            if cleanup_uncertain:
                failure = Failure(
                    "validation_cleanup_uncertain",
                    "Check or review process cleanup is uncertain; replacement is blocked.",
                )
            artifacts: list[Artifact] = []
            for reference in task.criteria.artifact_paths:
                try:
                    database.paths.artifact(root, reference)
                except ValueError:
                    continue
                artifacts.append(Artifact(uuid4(), owner, reference, reference in files))
            result = replace(
                original, artifacts=tuple(artifacts), checks=tuple(outcomes), failure=failure
            )
            accepted = failure is None and eligible
            if accepted:
                result.validate_success(task.criteria)
            for item in artifact_rows:
                item["verified"] = item["path"] in files
                if not item["verified"] and item["evidence"] is not None:
                    item["reason"] = "artifact_changed_after_initial_verification"
            write_private_json(
                report_path,
                {
                    "schema_version": 1,
                    "specification_digest": task.specification_digest,
                    "limits": asdict(run.limits),
                    "execution_failure": asdict(original.failure) if original.failure else None,
                    "validation_id": str(validation_id),
                    "owner": {
                        "run_id": str(owner.run_id),
                        "task_id": str(owner.task_id),
                        "attempt_id": str(owner.attempt_id),
                    },
                    "proposed_state": "succeeded" if accepted else "not_accepted",
                    "workspace": str(root),
                    "base_commit": workspace.base_commit,
                    "branch": workspace.branch,
                    "artifacts": artifact_rows,
                    "checks": check_rows,
                    "check_runner": type(runner).__name__,
                    "final_message": asdict(final) if final else None,
                    "final_message_source": "file" if final_filename else "client_transcript",
                    "usage": asdict(original.usage),
                    "failure": asdict(failure) if failure else None,
                    "review": review,
                    "limitations": [
                        "Acceptance covers only declared file criteria and named checks.",
                        "Checks are read-only and single-process; subprocesses are unsupported.",
                        "Monetary cost is unknown; changes remain in the owned workspace.",
                    ],
                },
            )
            with database.transaction():
                for artifact in artifacts:
                    store.artifacts.add(artifact, at=datetime.now(UTC))
                current = store.attempts.get(owner.attempt_id)
                if current != attempt:
                    raise ValidationError("attempt changed while validation was running")
                current_task = store.tasks.get(owner.task_id)
                graph_cancelled = owner_lost = False
                if graph is not None:
                    latest = database.connection.execute(
                        "SELECT owner_id,cancelled,ownership_lost FROM coordinators WHERE run_id=?",
                        (str(owner.run_id),),
                    ).fetchone()
                    graph_cancelled = bool(latest["cancelled"])
                    owner_lost = bool(
                        latest["ownership_lost"] or latest["owner_id"] != graph["owner_id"]
                    )
                    if current_task != task and current_task.state is not TaskState.CANCELLED:
                        raise ValidationError("task changed while validation was running")
                    if graph_cancelled or owner_lost:
                        task = current_task
                        accepted = False
                        result = replace(
                            result,
                            failure=Failure(
                                "validation_owner_lost" if owner_lost else "validation_cancelled",
                                "Coordinator fence rejected late validation acceptance.",
                                owner_lost,
                            ),
                        )
                if accepted:
                    if graph is not None:
                        from .bundles import digest

                        manifest = directory / "bundle.json"
                        database.connection.execute(
                            "INSERT INTO change_bundles VALUES (?,?,?,?,?)",
                            (
                                str(owner.attempt_id),
                                str(owner.run_id),
                                manifest.relative_to(database.paths.root).as_posix(),
                                digest(manifest.read_bytes()),
                                workspace.base_commit,
                            ),
                        )
                    store.attempts.update(
                        attempt, attempt.accept_result(result), at=datetime.now(UTC)
                    )
                    store.tasks.accept(task, owner.attempt_id, at=datetime.now(UTC))
                    if graph is None:
                        store.runs.transition(run, RunState.SUCCEEDED, at=datetime.now(UTC))
                else:
                    state = current.state
                    if state is AttemptState.RUNNING:
                        state = (
                            AttemptState.CANCELLED
                            if cancel.is_set() or graph_cancelled
                            else AttemptState.INTERRUPTED
                            if cleanup_uncertain or owner_lost
                            else AttemptState.FAILED
                        )
                        current = current.transition(state)
                        if task.state is not TaskState.CANCELLED:
                            store.tasks.transition(
                                task, TaskState(state.value), at=datetime.now(UTC)
                            )
                        if graph is None:
                            store.runs.transition(run, RunState(state.value), at=datetime.now(UTC))
                    store.attempts.update(
                        attempt, replace(current, result=result), at=datetime.now(UTC)
                    )
                if cleanup_uncertain:
                    _engine(store, owner, CleanupObserved(False, False, False), session.id)
                if prior_seconds is not None:
                    _engine(
                        store,
                        owner,
                        ExecutionTimingObserved(
                            prior_seconds + time.monotonic() - started, stopped=True
                        ),
                    )
                _engine(store, owner, ValidationFinished(validation_id, report_reference, accepted))
            return ValidationReport(validation_id, report_path, accepted, result)
