"""SQLite integrity, atomic lifecycle changes, and owned file references."""

import json
import os
import sqlite3
import stat
import sys
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import UUID, uuid4

from ai_orchestrator.domain.events import (
    Diagnostic,
    EventScope,
    EventSource,
    Observation,
    validate_event_order,
)
from ai_orchestrator.domain.models import (
    Artifact,
    Attempt,
    AttemptRef,
    AttemptResult,
    Capabilities,
    CheckResult,
    CheckStatus,
    ClientProfile,
    CompletionCriteria,
    InputKind,
    InputRequest,
    InputStatus,
    ProcessIdentity,
    Run,
    RunLimits,
    SandboxMode,
    Session,
    Support,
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
)
from ai_orchestrator.execution import UserInput
from ai_orchestrator.storage import codec
from ai_orchestrator.storage.database import SCHEMA_VERSION, Database, UnsupportedSchema
from ai_orchestrator.storage.repositories import StaleRecord, Store

NOW = datetime(2026, 12, 18, tzinfo=UTC)


class StorageFixture(unittest.TestCase):
    def setUp(self) -> None:
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name).resolve()
        self.db = Database(self.root / "state")
        self.addCleanup(self.db.close)
        self.store = Store(self.db)
        self.run_record = Run(uuid4(), "a goal", RunLimits(2, 1800, 1024), NOW)
        self.task = Task(
            uuid4(),
            self.run_record.id,
            "write result",
            CompletionCriteria(("result.txt",), ("unit",)),
        )
        self.profile = ClientProfile(
            uuid4(),
            "fixture",
            Path(sys.executable),
            ("fixture 1",),
            Capabilities(completion=Support.SUPPORTED, live_input=Support.SUPPORTED),
            SandboxMode.WORKSPACE_WRITE,
        )
        self.ref = AttemptRef(self.run_record.id, self.task.id, uuid4())
        self.workspace = Workspace(
            uuid4(), self.ref, self.db.paths.directory("workspaces/attempt"), "a" * 40, "attempt"
        )
        self.session = Session(uuid4(), self.ref)
        self.attempt = Attempt(self.ref, self.profile.id, self.workspace.id, self.task.criteria)
        self.store.runs.add(self.run_record)
        self.store.tasks.add_many((self.task,), at=NOW)
        self.store.profiles.add(self.profile)
        self.store.attempts.create(self.attempt, self.workspace, self.session, at=NOW)

    def running(self) -> Attempt:
        ready = self.store.tasks.transition(self.task, TaskState.READY, at=NOW)
        self.task = self.store.tasks.transition(ready, TaskState.RUNNING, at=NOW)
        starting = self.attempt.transition(AttemptState.STARTING)
        self.store.attempts.update(self.attempt, starting, at=NOW)
        running = replace(
            starting.transition(AttemptState.RUNNING), submission=SubmissionState.SUBMITTED
        )
        self.store.attempts.update(starting, running, at=NOW)
        return running

    def input_request(self) -> InputRequest:
        return InputRequest(
            uuid4(), self.ref, InputKind.CLARIFICATION, "Which text?", NOW, confirmed=True
        )


class PersistenceTests(StorageFixture):
    def test_old_task_and_check_payloads_keep_defaults_and_remain_updateable(self) -> None:
        payload = json.loads(codec.encode(self.task))
        del payload["record"]["specification_digest"]
        self.db.connection.execute(
            "UPDATE tasks SET payload=? WHERE id=?", (json.dumps(payload), str(self.task.id))
        )
        old_task = self.store.tasks.get(self.task.id)
        self.assertIsNone(old_task.specification_digest)
        self.store.tasks.transition(old_task, TaskState.READY, at=NOW)
        result = AttemptResult(
            self.ref,
            SubmissionState.SUBMITTED,
            CompletionState.CONFIRMED,
            ProcessState.EXITED,
            0,
            checks=(CheckResult("unit", CheckStatus.PASSED, 0),),
        )
        attempt = replace(self.attempt, result=result)
        payload = json.loads(codec.encode(attempt))
        del payload["record"]["result"]["checks"][0]["expected_exit_code"]
        self.db.connection.execute(
            "UPDATE attempts SET payload=? WHERE id=?",
            (json.dumps(payload), str(self.ref.attempt_id)),
        )
        old_attempt = self.store.attempts.get(self.ref.attempt_id)
        assert old_attempt.result is not None
        self.assertEqual(old_attempt.result.checks[0].expected_exit_code, 0)
        self.store.attempts.update(
            old_attempt, old_attempt.transition(AttemptState.STARTING), at=NOW
        )

    def test_profile_kind_roundtrip_and_legacy_codex_defaults(self) -> None:
        profile = replace(self.profile, adapter_kind="claude")
        self.assertEqual(codec.decode(ClientProfile, codec.encode(profile)), profile)
        for omit_container in (False, True):
            payload = json.loads(codec.encode(self.profile))
            del payload["record"]["adapter_kind"]
            if omit_container:
                del payload["record"]["container"]
            self.assertEqual(codec.decode(ClientProfile, json.dumps(payload)), self.profile)
        payload = json.loads(codec.encode(self.profile))
        payload["record"]["adapter_kind"] = "unknown"
        with self.assertRaises(ValueError):
            codec.decode(ClientProfile, json.dumps(payload))

    def test_reopen_round_trips_all_records_and_preserves_event_order(self) -> None:
        running = self.running()
        waiting = self.store.inputs.open(self.input_request())
        original_events = self.store.events.list(self.run_record.id)
        validate_event_order(original_events)
        self.db.close()
        with Database(self.db.state_dir) as reopened:
            store = Store(reopened)
            self.assertEqual(store.runs.get(self.run_record.id), self.run_record)
            self.assertEqual(store.tasks.get(self.task.id), self.task)
            self.assertEqual(store.profiles.get(self.profile.id), self.profile)
            self.assertEqual(store.attempts.get(self.ref.attempt_id), waiting)
            self.assertEqual(store.workspaces.get(self.workspace.id), self.workspace)
            self.assertEqual(store.sessions.get(self.session.id), self.session)
            self.assertEqual(store.events.list(self.run_record.id), original_events)
            pending = store.inputs.pending(self.run_record.id)
            self.assertEqual(len(pending), 1)
            owner = uuid4()
            store.inputs.claim(pending[0].id, owner, at=NOW)
            resolved = store.inputs.resolve(pending[0].id, owner, InputStatus.RESPONDED, at=NOW)
            resumed = waiting.resume(resolved)
            store.attempts.update(waiting, resumed, at=NOW)
            self.assertEqual(resumed.state, running.state)
            self.assertEqual(store.inputs.pending(self.run_record.id), ())
            new = store.events.append(
                Observation(
                    EventScope(self.run_record.id),
                    Diagnostic("test", "later"),
                    NOW,
                    EventSource.ENGINE,
                )
            )
            self.assertGreater(new.id, original_events[-1].id)
            self.assertEqual(store.events.list(self.run_record.id, after_id=new.id - 1), (new,))

    def test_task_dependencies_are_atomic_and_cannot_cross_runs(self) -> None:
        first = replace(self.task, id=uuid4())
        second = replace(
            self.task, id=uuid4(), dependencies=(first.id, self.task.id), parent_id=self.task.id
        )
        self.store.tasks.add_many((second, first), at=NOW)
        self.assertEqual(self.store.tasks.get(second.id), second)
        rows = self.db.connection.execute(
            "SELECT dependency_id FROM task_dependencies WHERE task_id=? ORDER BY position",
            (str(second.id),),
        ).fetchall()
        self.assertEqual(tuple(UUID(row[0]) for row in rows), second.dependencies)
        other_run = replace(self.run_record, id=uuid4())
        self.store.runs.add(other_run)
        invalid = replace(first, id=uuid4(), run_id=other_run.id, dependencies=(self.task.id,))
        before = self.store.events.list(other_run.id)
        with self.assertRaises(sqlite3.IntegrityError):
            self.store.tasks.add_many((invalid,), at=NOW)
        self.assertEqual(self.store.events.list(other_run.id), before)
        with self.assertRaises(KeyError):
            self.store.tasks.get(invalid.id)

    def test_state_change_rolls_back_if_its_event_fails(self) -> None:
        before = self.store.events.list(self.run_record.id)
        with patch(
            "ai_orchestrator.storage.repositories._append", side_effect=RuntimeError("event failed")
        ):
            with self.assertRaisesRegex(RuntimeError, "event failed"):
                self.store.tasks.transition(self.task, TaskState.READY, at=NOW)
        self.assertEqual(self.store.tasks.get(self.task.id), self.task)
        self.assertEqual(self.store.events.list(self.run_record.id), before)

    def test_outer_rollback_and_nested_savepoints(self) -> None:
        before = self.store.events.list(self.run_record.id)
        with self.assertRaisesRegex(RuntimeError, "abort batch"):
            with self.db.transaction():
                self.store.tasks.transition(self.task, TaskState.READY, at=NOW)
                raise RuntimeError("abort batch")
        self.assertEqual(self.store.tasks.get(self.task.id), self.task)
        self.assertEqual(self.store.events.list(self.run_record.id), before)
        with self.db.transaction():
            ready = self.store.tasks.transition(self.task, TaskState.READY, at=NOW)
            with self.assertRaises(sqlite3.IntegrityError):
                self.store.events.append(
                    Observation(
                        EventScope(uuid4()),
                        Diagnostic("test", "missing run"),
                        NOW,
                        EventSource.ENGINE,
                    )
                )
        self.assertEqual(self.store.tasks.get(self.task.id), ready)

    def test_compare_and_swap_rejects_stale_writers(self) -> None:
        self.store.tasks.transition(self.task, TaskState.READY, at=NOW)
        before = self.store.events.list(self.run_record.id)
        with self.assertRaises(StaleRecord):
            self.store.tasks.transition(self.task, TaskState.CANCELLED, at=NOW)
        self.assertEqual(self.store.events.list(self.run_record.id), before)

    def test_acceptance_checks_persisted_session_and_artifacts(self) -> None:
        running = self.running()
        starting = self.session.transition(ProcessState.STARTING)
        self.store.sessions.update(self.session, starting, at=NOW)
        active = starting.transition(
            ProcessState.RUNNING, process=ProcessIdentity(100, 100, 100, "owned-token")
        )
        self.store.sessions.update(starting, active, at=NOW)
        path = self.workspace.path / "result.txt"
        path.write_text("result")
        artifact = Artifact(uuid4(), self.ref, "result.txt", verified=True)
        self.store.artifacts.add(artifact, at=NOW)
        result = AttemptResult(
            self.ref,
            SubmissionState.SUBMITTED,
            CompletionState.CONFIRMED,
            ProcessState.EXITED,
            exit_code=0,
            artifacts=(artifact,),
            checks=(CheckResult("unit", CheckStatus.PASSED, 0),),
        )
        accepted = running.accept_result(result)
        with self.assertRaises(ValueError):
            self.store.attempts.update(running, accepted, at=NOW)
        exited = active.transition(ProcessState.EXITED, exit_code=0)
        self.store.sessions.update(active, exited, at=NOW)
        self.store.attempts.update(running, accepted, at=NOW)
        self.assertEqual(
            self.store.tasks.accept(self.task, self.ref.attempt_id, at=NOW).state,
            TaskState.SUCCEEDED,
        )
        self.assertEqual(self.store.attempts.get(self.ref.attempt_id), accepted)
        self.assertEqual(self.store.artifacts.get(artifact.id), artifact)
        self.assertEqual(self.store.sessions.get(exited.id), exited)

    def test_recording_artifact_verification_rejects_missing_data_and_stale_writers(self) -> None:
        artifact = Artifact(uuid4(), self.ref, "result.txt")
        self.store.artifacts.add(artifact, at=NOW)
        before = self.store.events.list(self.run_record.id)
        with self.assertRaises(ValueError):
            self.store.artifacts.mark_verified(artifact, at=NOW)
        self.assertEqual(self.store.events.list(self.run_record.id), before)
        (self.workspace.path / "result.txt").write_text("verified by caller")
        verified = self.store.artifacts.mark_verified(artifact, at=NOW)
        self.assertTrue(verified.verified)
        with self.assertRaises(StaleRecord):
            self.store.artifacts.mark_verified(artifact, at=NOW)
        self.assertEqual(self.store.artifacts.get(artifact.id), verified)

    def test_run_transitions_are_persisted_with_typed_events(self) -> None:
        running = self.store.runs.transition(self.run_record, RunState.RUNNING, at=NOW)
        self.assertEqual(self.store.runs.get(self.run_record.id), running)
        self.assertEqual(
            self.store.events.list(self.run_record.id)[-1].kind.value, "run_state_changed"
        )

    def test_schema_and_metadata_reject_corruption(self) -> None:
        payload = json.loads(codec.encode(self.task))
        payload["record"]["state"] = "invented"
        with self.assertRaises(ValueError):
            codec.decode(Task, json.dumps(payload))
        payload = json.loads(codec.encode(self.task))
        payload["record"]["response"] = "not allowed"
        with self.assertRaises(ValueError):
            codec.decode(Task, json.dumps(payload))
        self.db.connection.execute(
            "UPDATE tasks SET state='cancelled' WHERE id=?", (str(self.task.id),)
        )
        with self.assertRaises(ValueError):
            self.store.tasks.get(self.task.id)


class InputOwnershipTests(StorageFixture):
    def test_resolution_rejects_wrong_owner_and_duplicate_response(self) -> None:
        self.running()
        request = self.input_request()
        self.store.inputs.open(request)
        owner = uuid4()
        self.store.inputs.claim(request.id, owner, at=NOW)
        with self.assertRaises(ValueError):
            self.store.inputs.resolve(request.id, uuid4(), InputStatus.RESPONDED, at=NOW)
        with self.assertRaises(ValueError):
            self.store.inputs.claim(request.id, owner, at=NOW)
        self.store.inputs.resolve(request.id, owner, InputStatus.RESPONDED, at=NOW)
        with self.assertRaises(ValueError):
            self.store.inputs.resolve(request.id, owner, InputStatus.RESPONDED, at=NOW)
        response = UserInput(request.id, self.ref, owner, "private-response-value")
        with self.assertRaises(ValueError):
            codec.encode(response)
        for row in self.db.connection.execute(
            "SELECT payload FROM input_requests UNION ALL SELECT payload FROM events"
        ):
            self.assertNotIn("private-response-value", row[0])

    def test_two_connections_cannot_claim_the_same_input(self) -> None:
        self.running()
        request = self.input_request()
        self.store.inputs.open(request)
        barrier = threading.Barrier(2)

        def claim() -> UUID | None:
            with Database(self.db.state_dir) as connection:
                barrier.wait(timeout=5)
                owner = uuid4()
                try:
                    Store(connection).inputs.claim(request.id, owner, at=NOW)
                    return owner
                except ValueError:
                    return None

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = tuple(executor.map(lambda _: claim(), range(2)))
        winners = [value for value in results if value is not None]
        self.assertEqual(len(winners), 1)
        self.assertEqual(self.store.inputs.get(request.id).input_owner_id, winners[0])

    def test_only_one_pending_request_and_cancellation_requires_resolution(self) -> None:
        self.running()
        request = self.input_request()
        waiting = self.store.inputs.open(request)
        with self.assertRaises(ValueError):
            self.store.inputs.open(replace(request, id=uuid4()))
        with self.assertRaises(ValueError):
            self.store.attempts.update(waiting, waiting.transition(AttemptState.CANCELLED), at=NOW)
        owner = uuid4()
        self.store.inputs.claim(request.id, owner, at=NOW)
        self.store.inputs.resolve(request.id, owner, InputStatus.CANCELLED, at=NOW)
        cancelled = waiting.transition(AttemptState.CANCELLED)
        self.store.attempts.update(waiting, cancelled, at=NOW)
        self.assertEqual(self.store.inputs.pending(self.run_record.id), ())


class PathAndDatabaseTests(StorageFixture):
    def test_path_traversal_and_symlink_escapes_are_rejected(self) -> None:
        for reference in ("../outside", "/outside", "a/../outside"):
            with self.subTest(reference=reference), self.assertRaises(ValueError):
                self.db.paths.resolve(reference)
        outside = self.root / "outside"
        outside.mkdir()
        (self.db.state_dir / "escape").symlink_to(outside, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.db.paths.resolve("escape/result.txt")
        (self.workspace.path / "escape").symlink_to(outside, target_is_directory=True)
        with self.assertRaises(ValueError):
            self.store.artifacts.add(Artifact(uuid4(), self.ref, "escape/result.txt"), at=NOW)
        with self.assertRaises(ValueError):
            self.store.artifacts.add(
                Artifact(uuid4(), self.ref, "missing.txt", verified=True), at=NOW
            )

    def test_future_schema_is_rejected_without_modification(self) -> None:
        path = self.db.path
        self.db.connection.execute(f"PRAGMA user_version={SCHEMA_VERSION + 1}")
        self.db.close()
        before = path.read_bytes()
        permissions = path.stat().st_mode
        with self.assertRaises(UnsupportedSchema):
            Database(self.db.state_dir)
        self.assertEqual(path.read_bytes(), before)
        self.assertEqual(path.stat().st_mode, permissions)

    def test_failed_initial_migration_rolls_back_ddl_and_version(self) -> None:
        root = self.root / "broken"
        with patch(
            "ai_orchestrator.storage.database._initial_migration",
            return_value="CREATE TABLE incomplete(id INTEGER);\nINVALID SQL;\n",
        ):
            with self.assertRaises(sqlite3.DatabaseError):
                Database(root)
        with sqlite3.connect(root / "state.sqlite3") as connection:
            self.assertEqual(connection.execute("PRAGMA user_version").fetchone()[0], 0)
            self.assertEqual(connection.execute("SELECT name FROM sqlite_master").fetchall(), [])
        with Database(root) as database:
            self.assertEqual(
                database.connection.execute("PRAGMA user_version").fetchone()[0], SCHEMA_VERSION
            )

    def test_application_data_is_private_even_with_permissive_umask(self) -> None:
        previous = os.umask(0)
        try:
            with Database(self.root / "private" / "state") as database:
                child = database.paths.directory("one/two")
                for directory in (
                    database.state_dir.parent,
                    database.state_dir,
                    child.parent,
                    child,
                ):
                    self.assertEqual(stat.S_IMODE(directory.stat().st_mode), 0o700)
                self.assertEqual(stat.S_IMODE(database.path.stat().st_mode), 0o600)
        finally:
            os.umask(previous)
        exposed = self.root / "exposed"
        exposed.mkdir(mode=0o755)
        exposed.chmod(0o755)
        with self.assertRaises(PermissionError):
            Database(exposed)
        self.assertEqual(stat.S_IMODE(exposed.stat().st_mode), 0o755)


if __name__ == "__main__":
    unittest.main()
