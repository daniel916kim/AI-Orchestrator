"""Transactional repositories; no scheduling, recovery, or process execution."""

import json
from dataclasses import fields, replace
from datetime import datetime
from pathlib import Path
from uuid import UUID

from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.events import (
    ArtifactRecorded,
    AttemptStateChanged,
    CompletionObserved,
    Diagnostic,
    Event,
    EventScope,
    EventSource,
    InputRequested,
    InputResolved,
    Observation,
    OutputRecorded,
    ProcessStateChanged,
    RunStateChanged,
    SubmissionObserved,
    TaskStateChanged,
)
from ai_orchestrator.domain.models import (
    Artifact,
    Attempt,
    ClientProfile,
    InputRequest,
    InputStatus,
    Run,
    Session,
    Task,
    Workspace,
)
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
    require_attempt_transition,
    require_process_transition,
    require_run_transition,
)

from . import codec
from .database import Database

type Record = Run | Task | Attempt | ClientProfile | Session | Workspace | Artifact | InputRequest
type Scalar = str | int | None
_TABLES: dict[type[object], str] = {
    Run: "runs",
    Task: "tasks",
    Attempt: "attempts",
    ClientProfile: "client_profiles",
    Session: "sessions",
    Workspace: "workspaces",
    Artifact: "artifacts",
    InputRequest: "input_requests",
}


class StaleRecord(ValueError):
    """The persisted record changed since the caller read it."""


def _columns(record: Record) -> dict[str, Scalar]:
    result: dict[str, Scalar] = {
        "id": str(record.owner.attempt_id if isinstance(record, Attempt) else record.id)
    }
    if isinstance(record, (Run, Task, Attempt, Session)):
        result["state"] = record.state.value
    if isinstance(record, Task):
        result.update(
            role=record.role.value,
            run_id=str(record.run_id),
            parent_id=None if record.parent_id is None else str(record.parent_id),
        )
    if isinstance(record, (Attempt, Session, Workspace, Artifact, InputRequest)):
        result.update(run_id=str(record.owner.run_id), task_id=str(record.owner.task_id))
        if not isinstance(record, Attempt):
            result["attempt_id"] = str(record.owner.attempt_id)
    if isinstance(record, Attempt):
        result.update(
            profile_id=str(record.profile_id),
            workspace_id=str(record.workspace_id),
            pending_input_id=None
            if record.pending_input_id is None
            else str(record.pending_input_id),
        )
    if isinstance(record, Workspace):
        result["path"] = str(record.path)
    if isinstance(record, Artifact):
        result.update(path=record.path, verified=int(record.verified))
    if isinstance(record, InputRequest):
        result.update(
            status=record.status.value,
            input_owner_id=None if record.input_owner_id is None else str(record.input_owner_id),
        )
    return result


def _unchanged(previous: Record, current: Record, mutable: set[str]) -> None:
    if type(previous) is not type(current) or any(
        getattr(previous, field.name) != getattr(current, field.name)
        for field in fields(previous)
        if field.name not in mutable
    ):
        raise ValueError("update changes immutable record fields")


class Records[T: Record]:
    def __init__(self, database: Database, kind: type[T]) -> None:
        self.db = database
        self.kind = kind

    def get(self, identifier: UUID) -> T:
        v.identifier(identifier, "record id")
        row = self.db.connection.execute(
            f"SELECT * FROM {_TABLES[self.kind]} WHERE id=?", (str(identifier),)
        ).fetchone()
        if row is None:
            raise KeyError("record not found")
        record = codec.decode(self.kind, row["payload"])
        if any(
            row[key] != value
            for key, value in _columns(record).items()
            if key in row.keys() or key != "role"
        ):
            raise ValueError("record metadata and relational columns disagree")
        return record

    def _add(self, record: T) -> None:
        if type(record) is not self.kind:
            raise ValueError("wrong record type for repository")
        columns = _columns(record) | {"payload": codec.encode(record)}
        names = ",".join(columns)
        placeholders = ",".join("?" for _ in columns)
        self.db.connection.execute(
            f"INSERT INTO {_TABLES[self.kind]} ({names}) VALUES ({placeholders})",
            tuple(columns.values()),
        )

    def _replace(self, previous: T, current: T) -> None:
        if _columns(previous)["id"] != _columns(current)["id"]:
            raise ValueError("record ID cannot change")
        columns = _columns(current) | {"payload": codec.encode(current)}
        row = self.db.connection.execute(
            f"SELECT payload FROM {_TABLES[self.kind]} WHERE id=?", (_columns(previous)["id"],)
        ).fetchone()
        if row is None or self.get(UUID(str(_columns(previous)["id"]))) != previous:
            raise StaleRecord("record changed or was removed")
        # Compare actual bytes when old payloads omit new optional defaults.
        expected_payload = row["payload"]
        changed = self.db.connection.execute(
            f"UPDATE {_TABLES[self.kind]} SET {','.join(key + '=?' for key in columns)} "
            "WHERE id=? AND payload=?",
            (*columns.values(), _columns(previous)["id"], expected_payload),
        )
        if changed.rowcount != 1:
            raise StaleRecord("record changed or was removed")

    def _event(
        self,
        scope: EventScope,
        payload: Diagnostic
        | RunStateChanged
        | TaskStateChanged
        | AttemptStateChanged
        | ProcessStateChanged
        | SubmissionObserved
        | CompletionObserved
        | InputRequested
        | InputResolved
        | ArtifactRecorded,
        at: datetime,
        source: EventSource = EventSource.ENGINE,
    ) -> Event:
        return _append(self.db, Observation(scope, payload, at, source))


def _append(db: Database, observation: Observation) -> Event:
    if type(observation) is not Observation:
        raise ValueError("storage assigns event IDs; recorded events cannot be appended")
    scope = observation.scope
    if isinstance(observation.payload, OutputRecorded):
        db.paths.resolve(observation.payload.path)
    if isinstance(observation.payload, ArtifactRecorded):
        artifact = Records(db, Artifact).get(observation.payload.artifact_id)
        if EventScope.for_attempt(artifact.owner, scope.session_id) != scope:
            raise ValueError("artifact event provenance does not match its owner")
    representation = observation.record(1).to_dict()
    cursor = db.connection.execute(
        "INSERT INTO events(run_id,task_id,attempt_id,session_id,observed_at,source,kind,payload) "
        "VALUES (?,?,?,?,?,?,?,?)",
        (
            str(scope.run_id),
            None if scope.task_id is None else str(scope.task_id),
            None if scope.attempt_id is None else str(scope.attempt_id),
            None if scope.session_id is None else str(scope.session_id),
            observation.observed_at.isoformat(),
            observation.source.value,
            representation["kind"],
            json.dumps(representation["payload"], ensure_ascii=False, allow_nan=False),
        ),
    )
    assert cursor.lastrowid is not None
    return observation.record(cursor.lastrowid)


class EventRepository:
    def __init__(self, database: Database) -> None:
        self.db = database

    def append(self, observation: Observation) -> Event:
        if isinstance(
            observation.payload,
            (
                RunStateChanged,
                TaskStateChanged,
                AttemptStateChanged,
                ProcessStateChanged,
                InputRequested,
                InputResolved,
            ),
        ):
            raise ValueError(
                "use record repositories to atomically change state and input metadata"
            )
        with self.db.transaction():
            return _append(self.db, observation)

    def list(
        self, run_id: UUID, *, after_id: int = 0, attempt_id: UUID | None = None, limit: int = 1000
    ) -> tuple[Event, ...]:
        v.identifier(run_id, "run id")
        v.integer(after_id, "event cursor", minimum=0)
        v.integer(limit, "event limit", minimum=1)
        if attempt_id is not None:
            v.identifier(attempt_id, "attempt id")
        rows = self.db.connection.execute(
            "SELECT * FROM events WHERE run_id=? AND id>? AND (? IS NULL OR attempt_id=?) "
            "ORDER BY id LIMIT ?",
            (
                str(run_id),
                after_id,
                None if attempt_id is None else str(attempt_id),
                None if attempt_id is None else str(attempt_id),
                limit,
            ),
        ).fetchall()
        return tuple(
            Event.from_dict(
                {
                    "version": 1,
                    "id": row["id"],
                    "scope": {
                        key: row[key] for key in ("run_id", "task_id", "attempt_id", "session_id")
                    },
                    "observed_at": row["observed_at"],
                    "source": row["source"],
                    "kind": row["kind"],
                    "payload": json.loads(row["payload"]),
                }
            )
            for row in rows
        )


class ProfileRepository(Records[ClientProfile]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, ClientProfile)

    def add(self, profile: ClientProfile) -> None:
        with self.db.transaction():
            self._add(profile)


class RunRepository(Records[Run]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, Run)

    def add(self, run: Run) -> None:
        if run.state is not RunState.PENDING:
            raise ValueError("a new run must be pending")
        with self.db.transaction():
            self._add(run)
            self._event(
                EventScope(run.id), Diagnostic("run_created", "Run created"), run.created_at
            )

    def transition(self, previous: Run, target: RunState, *, at: datetime) -> Run:
        require_run_transition(previous.state, target)
        current = replace(previous, state=target)
        with self.db.transaction():
            self._replace(previous, current)
            self._event(EventScope(current.id), RunStateChanged(previous.state, target), at)
        return current


class TaskRepository(Records[Task]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, Task)

    def add_many(self, tasks: tuple[Task, ...], *, at: datetime) -> None:
        with self.db.transaction():
            for task in tasks:
                if task.state is not TaskState.PENDING:
                    raise ValueError("new tasks must be pending")
                self._add(task)
                self.db.connection.executemany(
                    "INSERT INTO task_dependencies(task_id,run_id,dependency_id,position) "
                    "VALUES (?,?,?,?)",
                    (
                        (str(task.id), str(task.run_id), str(dependency), index)
                        for index, dependency in enumerate(task.dependencies)
                    ),
                )
                self._event(
                    EventScope(task.run_id, task.id), Diagnostic("task_created", "Task created"), at
                )

    def bind_brief(self, previous: Task, brief: str, *, at: datetime) -> Task:
        """Bind controller context once, before allocating the reserved attempt."""
        with self.db.transaction():
            if (
                previous.state is not TaskState.RUNNING
                or self.db.connection.execute(
                    "SELECT 1 FROM attempts WHERE task_id=? AND NOT EXISTS "
                    "(SELECT 1 FROM startup_retries r WHERE r.task_id=attempts.task_id "
                    "AND r.state='consumed' AND NOT EXISTS "
                    "(SELECT 1 FROM attempts a WHERE a.id=r.attempt_id))",
                    (str(previous.id),),
                ).fetchone()
            ):
                raise ValueError("brief binding requires a reserved task without attempts")
            current = replace(previous, brief=brief)
            self._replace(previous, current)
            self._event(
                EventScope(current.run_id, current.id),
                Diagnostic("task_brief_bound", "Controller brief prepared"),
                at,
            )
            return current

    def transition(self, previous: Task, target: TaskState, *, at: datetime) -> Task:
        return self._save(previous, previous.transition(target), at)

    def accept(self, previous: Task, attempt_id: UUID, *, at: datetime) -> Task:
        with self.db.transaction():
            attempt = Records(self.db, Attempt).get(attempt_id)
            return self._save(previous, previous.accept_attempt(attempt), at)

    def _save(self, previous: Task, current: Task, at: datetime) -> Task:
        with self.db.transaction():
            self._replace(previous, current)
            self._event(
                EventScope(current.run_id, current.id),
                TaskStateChanged(previous.state, current.state),
                at,
            )
        return current


class AttemptRepository(Records[Attempt]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, Attempt)

    def create(
        self, attempt: Attempt, workspace: Workspace, session: Session, *, at: datetime
    ) -> None:
        if (
            attempt.state is not AttemptState.PENDING
            or attempt.submission is not SubmissionState.NOT_SUBMITTED
            or attempt.completion is not CompletionState.NOT_OBSERVED
            or attempt.result is not None
            or session.state is not ProcessState.CREATED
            or session.process is not None
            or workspace.owner != attempt.owner
            or session.owner != attempt.owner
            or workspace.id != attempt.workspace_id
        ):
            raise ValueError("attempt creation requires matching fresh records")
        root = workspace.path.resolve()
        if root == self.db.paths.root or not root.is_relative_to(self.db.paths.root):
            raise ValueError("workspace must be below the owned state directory")
        with self.db.transaction():
            task = Records(self.db, Task).get(attempt.owner.task_id)
            if task.run_id != attempt.owner.run_id or task.criteria != attempt.criteria:
                raise ValueError("attempt criteria or ownership does not match task")
            self._add(attempt)
            Records(self.db, Workspace)._add(workspace)
            Records(self.db, Session)._add(session)
            self._event(
                EventScope.for_attempt(attempt.owner, session.id),
                Diagnostic("attempt_created", "Attempt and session created"),
                at,
            )

    def update(self, previous: Attempt, current: Attempt, *, at: datetime) -> None:
        _unchanged(
            previous,
            current,
            {"state", "submission", "completion", "result", "pending_input_id", "resume_state"},
        )
        if previous == current:
            raise ValueError("attempt update must change metadata")
        if current.submission is not previous.submission and (
            current.submission is SubmissionState.NOT_SUBMITTED
            or previous.submission is SubmissionState.SUBMITTED
        ):
            raise ValueError("confirmed submission cannot be reset")
        with self.db.transaction():
            if previous.state != current.state:
                require_attempt_transition(previous.state, current.state)
                if current.state is AttemptState.WAITING_FOR_INPUT:
                    assert current.pending_input_id is not None
                    request = Records(self.db, InputRequest).get(current.pending_input_id)
                    expected = previous.wait_for_input(request)
                    if current.resume_state != expected.resume_state:
                        raise ValueError("input wait origin changed")
                elif previous.state is AttemptState.WAITING_FOR_INPUT:
                    assert previous.pending_input_id is not None
                    request = Records(self.db, InputRequest).get(previous.pending_input_id)
                    if current.state in (AttemptState.RUNNING, AttemptState.STARTING):
                        if previous.resume(request).state != current.state:
                            raise ValueError("input resume target changed")
                    elif request.status is InputStatus.PENDING:
                        raise ValueError("resolve pending input before finishing an attempt")
            elif (previous.pending_input_id, previous.resume_state) != (
                current.pending_input_id,
                current.resume_state,
            ):
                raise ValueError("pending input identity cannot change in place")
            if current.result is not None:
                for artifact in current.result.artifacts:
                    if Records(self.db, Artifact).get(artifact.id) != artifact:
                        raise ValueError("result artifact differs from its persisted record")
                    if (
                        artifact.verified
                        and not ArtifactRepository(self.db).path(artifact).is_file()
                    ):
                        raise ValueError("verified result artifact is no longer available")
                if current.state is AttemptState.SUCCEEDED:
                    row = self.db.connection.execute(
                        "SELECT id FROM sessions WHERE attempt_id=?",
                        (str(current.owner.attempt_id),),
                    ).fetchone()
                    if row is None:
                        raise ValueError("accepted attempt has no persisted session")
                    session = Records(self.db, Session).get(UUID(row["id"]))
                    if (current.result.process_state, current.result.exit_code) != (
                        session.state,
                        session.exit_code,
                    ):
                        raise ValueError(
                            "accepted process evidence differs from the persisted session"
                        )
            self._replace(previous, current)
            scope = EventScope.for_attempt(current.owner)
            if previous.state != current.state:
                self._event(scope, AttemptStateChanged(previous.state, current.state), at)
            if previous.submission != current.submission:
                self._event(scope, SubmissionObserved(current.submission), at)
            if previous.completion != current.completion:
                self._event(scope, CompletionObserved(current.completion), at)
            self._event(scope, Diagnostic("attempt_updated", "Attempt metadata updated"), at)


class SessionRepository(Records[Session]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, Session)

    def update(self, previous: Session, current: Session, *, at: datetime) -> None:
        _unchanged(
            previous, current, {"state", "size", "process", "exit_code", "client_session_id"}
        )
        if previous.process is not None and current.process != previous.process:
            raise ValueError("owned process identity cannot be replaced")
        if previous.exit_code is not None and previous.exit_code != current.exit_code:
            raise ValueError("observed process exit cannot be changed")
        if previous.state != current.state:
            require_process_transition(previous.state, current.state)
        with self.db.transaction():
            self._replace(previous, current)
            scope = EventScope.for_attempt(current.owner, current.id)
            if previous.state != current.state:
                self._event(
                    scope, ProcessStateChanged(previous.state, current.state, current.exit_code), at
                )
            else:
                self._event(scope, Diagnostic("session_updated", "Session metadata updated"), at)


class ArtifactRepository(Records[Artifact]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, Artifact)

    def path(self, artifact: Artifact) -> Path:
        attempt = Records(self.db, Attempt).get(artifact.owner.attempt_id)
        if attempt.owner != artifact.owner:
            raise ValueError("artifact ownership does not match attempt")
        workspace = Records(self.db, Workspace).get(attempt.workspace_id)
        return self.db.paths.artifact(workspace.path, artifact.path)

    def add(self, artifact: Artifact, *, at: datetime) -> None:
        with self.db.transaction():
            path = self.path(artifact)
            if artifact.verified and not path.is_file():
                raise ValueError("verified artifact must exist as a file")
            self._add(artifact)
            self._event(EventScope.for_attempt(artifact.owner), ArtifactRecorded(artifact.id), at)

    def mark_verified(self, previous: Artifact, *, at: datetime) -> Artifact:
        """Record caller-supplied content/check verification, not perform those checks."""
        if previous.verified:
            raise ValueError("artifact is already verified")
        with self.db.transaction():
            if not self.path(previous).is_file():
                raise ValueError("verified artifact must exist as a file")
            current = replace(previous, verified=True)
            self._replace(previous, current)
            self._event(
                EventScope.for_attempt(current.owner),
                Diagnostic("artifact_verified", "Artifact verification recorded"),
                at,
            )
        return current


class InputRepository(Records[InputRequest]):
    def __init__(self, db: Database) -> None:
        super().__init__(db, InputRequest)

    def open(self, request: InputRequest, *, source: EventSource = EventSource.ENGINE) -> Attempt:
        if request.status is not InputStatus.PENDING or request.input_owner_id is not None:
            raise ValueError("new input requests must be pending and unowned")
        with self.db.transaction():
            attempt = Records(self.db, Attempt).get(request.owner.attempt_id)
            waiting = attempt.wait_for_input(request)
            self._add(request)
            AttemptRepository(self.db).update(attempt, waiting, at=request.created_at)
            self._event(
                EventScope.for_attempt(request.owner),
                InputRequested(request.id, request.kind, request.confirmed),
                request.created_at,
                source,
            )
        return waiting

    def _active(self, identifier: UUID) -> InputRequest:
        from .recovery import require_live_request

        require_live_request(self.db, "input_requests", str(identifier))
        request = self.get(identifier)
        attempt = Records(self.db, Attempt).get(request.owner.attempt_id)
        if (
            attempt.state is not AttemptState.WAITING_FOR_INPUT
            or attempt.pending_input_id != request.id
        ):
            raise StaleRecord("input request is no longer active")
        return request

    def claim(self, identifier: UUID, owner_id: UUID, *, at: datetime) -> InputRequest:
        with self.db.transaction():
            previous = self._active(identifier)
            current = previous.claim(owner_id)
            self._replace(previous, current)
            self._event(
                EventScope.for_attempt(current.owner),
                Diagnostic("input_claimed", "Input owner claimed"),
                at,
            )
        return current

    def release(self, identifier: UUID, owner_id: UUID, *, at: datetime) -> InputRequest:
        """Detach an owner without resolving the request or recording response text."""
        with self.db.transaction():
            previous = self._active(identifier)
            if previous.status is not InputStatus.PENDING or previous.input_owner_id != owner_id:
                raise StaleRecord("input claim is no longer owned")
            current = replace(previous, input_owner_id=None)
            self._replace(previous, current)
            self._event(
                EventScope.for_attempt(current.owner),
                Diagnostic("input_released", "Input owner released"),
                at,
            )
        return current

    def resolve(
        self, identifier: UUID, owner_id: UUID, status: InputStatus, *, at: datetime
    ) -> InputRequest:
        """Persist metadata only; no input bytes are accepted, stored, or sent."""
        with self.db.transaction():
            previous = self._active(identifier)
            current = previous.resolve(identifier, owner_id, status, at)
            self._replace(previous, current)
            self._event(
                EventScope.for_attempt(current.owner),
                InputResolved(identifier, owner_id, status),
                at,
                EventSource.OPERATOR,
            )
        return current

    def pending(self, run_id: UUID) -> tuple[InputRequest, ...]:
        v.identifier(run_id, "run id")
        rows = self.db.connection.execute(
            "SELECT id FROM input_requests WHERE run_id=? AND status='pending' ORDER BY id",
            (str(run_id),),
        ).fetchall()
        from .recovery import require_live_request

        result = []
        for row in rows:
            try:
                require_live_request(self.db, "input_requests", row["id"])
            except StaleRecord:
                continue
            result.append(self.get(UUID(row["id"])))
        return tuple(result)

    def cancel_for_cleanup(self, identifier: UUID, cleanup_owner: UUID, *, at: datetime) -> None:
        """Retire metadata from a live cleanup path, never authorize input delivery."""
        with self.db.transaction():
            previous = self.get(identifier)
            attempt = AttemptRepository(self.db).get(previous.owner.attempt_id)
            if attempt.pending_input_id != identifier or previous.status is not InputStatus.PENDING:
                raise StaleRecord("cleanup input is no longer pending")
            owner = previous.input_owner_id or cleanup_owner
            current = replace(
                previous, input_owner_id=owner, status=InputStatus.CANCELLED, resolved_at=at
            )
            self._replace(previous, current)
            self._event(
                EventScope.for_attempt(current.owner),
                InputResolved(identifier, owner, current.status),
                at,
                EventSource.ENGINE,
            )


class Store:
    """Repositories share one connection. Do not await while holding a transaction."""

    def __init__(self, database: Database) -> None:
        self.db = database
        self.runs = RunRepository(database)
        self.profiles = ProfileRepository(database)
        self.tasks = TaskRepository(database)
        self.attempts = AttemptRepository(database)
        self.sessions = SessionRepository(database)
        self.workspaces = Records(database, Workspace)
        self.artifacts = ArtifactRepository(database)
        self.inputs = InputRepository(database)
        self.events = EventRepository(database)
