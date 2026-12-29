"""Request loss, revisioned reconciliation and offline inspection without clients."""

import asyncio
import json
import subprocess
import sys
from unittest.mock import patch
from uuid import uuid4

import test_integration
import test_storage
from fixtures.schema import PLANNING_DOWNGRADE
from test_supervisor import SupervisorFixture

from ai_orchestrator.domain.events import CleanupObserved, EventScope, EventSource, Observation
from ai_orchestrator.domain.models import InputStatus
from ai_orchestrator.domain.recovery import RecoveryRecord
from ai_orchestrator.domain.states import AttemptState, RunState
from ai_orchestrator.orchestration.backend import BackendBusy, PtyExecutionBackend
from ai_orchestrator.orchestration.inspection import Inspections
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.recovery import RecoveryRepository
from ai_orchestrator.storage.repositories import StaleRecord, Store


class RequestRecoveryTests(test_storage.StorageFixture):
    def restart(self) -> Reconciliation:
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        return recovery

    def record(self, recovery: Reconciliation, kind: str) -> RecoveryRecord:
        row = self.db.connection.execute(
            "SELECT id FROM recovery_records WHERE resource_kind=?", (kind,)
        ).fetchone()
        return recovery.records.get(row[0])

    def test_each_delivery_boundary_is_historical_and_never_replayed(self) -> None:
        self.running()
        request = self.input_request()
        self.store.inputs.open(request)
        owner = uuid4()
        self.store.inputs.claim(request.id, owner, at=test_storage.NOW)
        inspector = Inspections(self.store)
        inspection = inspector.open(self.ref, self.session.id, "unknown", live=True)
        self.db.connection.execute(
            "UPDATE inspection_requests SET owner_id=?,inspected_cursor=0 WHERE id=?",
            (str(owner), str(inspection.id)),
        )
        for state in (None, "started", "uncertain", "acknowledged"):
            with self.subTest(state=state):
                # Independent crash boundary, retaining the same original request metadata.
                self.db.connection.execute("DELETE FROM recovery_events")
                self.db.connection.execute("DELETE FROM recovery_records")
                if state is not None:
                    self.db.connection.execute(
                        "INSERT OR REPLACE INTO input_deliveries VALUES (?,?,?,?)",
                        (str(request.id), str(self.session.id), str(owner), state),
                    )
                before = self.db.connection.execute(
                    "SELECT payload FROM input_requests"
                ).fetchone()[0]
                with patch("subprocess.Popen", side_effect=AssertionError("must not launch")):
                    recovery = self.restart()
                record = self.record(recovery, "input_requests")
                evidence = json.loads(record.evidence)
                self.assertEqual(evidence["stale_claim"], str(owner))
                if state is not None:
                    self.assertEqual(
                        evidence["delivery"],
                        "acknowledged"
                        if state == "acknowledged"
                        else "delivery_uncertain_never_replay",
                    )
                for operation in (
                    lambda: self.store.inputs.claim(request.id, uuid4(), at=test_storage.NOW),
                    lambda: self.store.inputs.release(request.id, owner, at=test_storage.NOW),
                    lambda: self.store.inputs.resolve(
                        request.id, owner, InputStatus.RESPONDED, at=test_storage.NOW
                    ),
                    lambda: inspector.claim(inspection.id, self.ref, self.session.id, uuid4()),
                    lambda: inspector.release(inspection.id, owner),
                ):
                    with self.assertRaises(StaleRecord):
                        operation()
                self.assertEqual(self.store.inputs.pending(self.ref.run_id), ())
                self.assertIsNone(inspector.current(self.session.id))
                snapshot = inspect_run(self.store, self.ref.run_id)
                self.assertEqual(
                    snapshot["pending_interventions"],
                    {
                        "input_requests": 0,
                        "inspection_requests": 0,
                        "coordinator_requests": 0,
                    },
                )
                self.assertEqual(
                    before,
                    self.db.connection.execute("SELECT payload FROM input_requests").fetchone()[0],
                )

    def test_revision_idempotency_and_second_crash_preserve_request_decision(self) -> None:
        self.running()
        request = self.input_request()
        self.store.inputs.open(request)
        with patch.object(RecoveryRepository, "decide", side_effect=RuntimeError("crash")):
            with self.assertRaisesRegex(RuntimeError, "crash"):
                self.restart()
        recovery = self.restart()
        record = self.record(recovery, "input_requests")
        with self.assertRaises(StaleRecord):
            recovery.reconcile(record.id, record.revision - 1)
        result = recovery.reconcile(record.id, record.revision)
        count = self.db.connection.execute("SELECT count(*) FROM recovery_events").fetchone()[0]
        self.assertEqual(recovery.reconcile(record.id, record.revision), result)
        self.restart()
        self.assertEqual(recovery.reconcile(record.id, record.revision), result)
        self.assertEqual(
            count, self.db.connection.execute("SELECT count(*) FROM recovery_events").fetchone()[0]
        )
        self.assertTrue(recovery.records.has_holds())
        with self.assertRaises(BackendBusy):
            PtyExecutionBackend(self.store).require_capacity()

    def test_operator_cannot_clear_native_process_or_workspace_uncertainty(self) -> None:
        self.running()
        recovery = self.restart()
        for kind in ("attempts", "sessions", "workspaces", "runs", "tasks"):
            record = self.record(recovery, kind)
            with self.subTest(kind=kind), self.assertRaises(ValueError):
                recovery.reconcile(record.id, record.revision)
            self.assertEqual(recovery.records.get(record.id), record)
        for revision in (-1, True, "1"):
            with self.assertRaises(ValueError):
                recovery.reconcile(record.id, revision)  # type: ignore[arg-type]

    def test_verified_cleanup_releases_fences_without_accepting_or_resuming(self) -> None:
        running = self.running()
        self.store.attempts.update(
            running, running.transition(AttemptState.FAILED), at=test_storage.NOW
        )
        self.store.events.append(
            Observation(
                EventScope.for_attempt(self.ref, self.session.id),
                CleanupObserved(True, True, True),
                test_storage.NOW,
                EventSource.ENGINE,
            )
        )
        original = self.store.attempts.get(self.ref.attempt_id)
        recovery = self.restart()
        for kind in ("attempts", "sessions", "tasks", "runs"):
            record = self.record(recovery, kind)
            recovery.reconcile(record.id, record.revision)
        self.assertFalse(recovery.records.has_holds())
        PtyExecutionBackend(self.store).require_capacity()
        self.assertEqual(self.store.attempts.get(self.ref.attempt_id), original)
        self.assertEqual(self.store.runs.get(self.ref.run_id).state, RunState.INTERRUPTED)
        self.assertFalse(self.restart().records.has_holds())

    def test_offline_inspection_is_bounded_and_does_not_execute(self) -> None:
        self.running()
        self.store.inputs.open(self.input_request())
        self.restart()
        with Database(self.db.state_dir, read_only=True) as database:
            with patch("subprocess.Popen", side_effect=AssertionError("offline execution")):
                page = RecoveryRepository(database).inspect(run_id=str(self.ref.run_id))
                inspect_run(Store(database), self.ref.run_id)
        self.assertEqual(page["version"], 1)
        self.assertLessEqual(len(json.dumps(page).encode()), 132 * 1024)
        records = page["records"]
        assert isinstance(records, list)
        self.assertTrue(all(not item["actionable"] for item in records))
        self.assertTrue(all("events" in item for item in records))


class RecoveryIPCTests(SupervisorFixture):
    async def test_exact_reconciliation_is_durable_and_new_run_requires_submission(self) -> None:
        abandoned = str(uuid4())
        with Database(self.state) as database:
            database.connection.execute(
                "INSERT INTO start_requests(id,digest) VALUES (?,'interrupted')", (abandoned,)
            )
        client = await self.launch()
        page = (await client.request("recovery_inspect", {"run_id": None, "after": ""}, version=3))[
            "result"
        ]
        assert isinstance(page, dict)
        records = page["records"]
        assert isinstance(records, list)
        record = records[0]
        params = {"recovery_id": record["id"], "expected_revision": record["revision"]}
        stale = await client.request(
            "recovery_reconcile",
            {
                **params,
                "expected_revision": record["revision"] - 1,
            },
            version=3,
        )
        self.assertEqual(stale["error"], "cleanup_unresolved")
        first, second = await asyncio.gather(
            client.request("recovery_reconcile", params, version=3),
            self.reconcile_from_new_connection(params),
        )
        self.assertNotIn("error", first)
        self.assertEqual(first["result"], second["result"])
        with Database(self.state, read_only=True) as database:
            self.assertEqual(
                database.connection.execute("SELECT count(*) FROM runs").fetchone()[0], 0
            )
            self.assertEqual(
                database.connection.execute(
                    "SELECT count(*) FROM recovery_events "
                    "WHERE reason='explicit_interruption_reconciled'"
                ).fetchone()[0],
                1,
            )
        run = await self.start(client)
        await client.request("cancel", {"run_id": run["run_id"]})

    async def reconcile_from_new_connection(self, params: dict[str, object]) -> dict[str, object]:
        client = await self.connect()
        return await client.request("recovery_reconcile", params, version=3)

    async def test_cli_reads_offline_recovery_without_starting_supervisor(self) -> None:
        with Database(self.state) as database:
            database.connection.execute(
                "INSERT INTO start_requests(id,digest) VALUES (?,'interrupted')", (str(uuid4()),)
            )
            Reconciliation(Store(database), str(uuid4())).startup()
        result = await asyncio.to_thread(
            subprocess.run,
            [
                sys.executable,
                "-m",
                "ai_orchestrator",
                "recovery",
                "inspect",
                "--state-dir",
                str(self.state),
            ],
            env=self.environment,
            capture_output=True,
            text=True,
            timeout=10,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["hold_count"], 1)
        self.assertFalse((self.state / "service" / "ipc.sock").exists())

    async def test_recovery_protocol_version_validation_and_no_live_request_loss(self) -> None:
        client = await self.launch()
        self.assertEqual(
            (await client.request("manual_input", version=3))["error"], "unsupported_operation"
        )
        run = await self.start(client)
        request = await self.pending(client, run)
        params = {"run_id": run["run_id"], "after": ""}
        self.assertEqual(
            (await client.request("recovery_inspect", params))["error"], "unsupported_operation"
        )
        response = await client.request("recovery_inspect", params, version=3)
        result = response["result"]
        assert isinstance(result, dict)
        self.assertEqual(result["records"], [])
        claim = {"run_id": run["run_id"], "request_id": request["id"]}
        self.assertNotIn("error", await client.request("claim", claim))
        await client.close()
        replacement = await self.connect()
        for _ in range(100):
            response = await replacement.request("claim", claim)
            if "error" not in response:
                break
            await asyncio.sleep(0.01)
        self.assertNotIn("error", response)
        self.assertEqual((await self.pending(replacement, run))["id"], request["id"])
        self.assertEqual(
            (
                await replacement.request(
                    "recovery_reconcile",
                    {
                        "recovery_id": str(uuid4()),
                        "expected_revision": True,
                    },
                    version=3,
                )
            )["error"],
            "request_rejected",
        )
        await replacement.request("release", claim)
        await replacement.request("cancel", {"run_id": run["run_id"]})


class CoordinatorRequestRecoveryTests(test_integration.IntegrationFixture):
    def test_incomplete_checks_need_separate_cleanup_proof_and_never_become_passes(self) -> None:
        coordinator, _ = self.graph(count=1)
        run_id = str(coordinator.run_id)
        work = coordinator.reserve_work("validation", at=test_storage.NOW)
        git_work = coordinator.reserve_work("git", at=test_storage.NOW)
        assert work is not None and git_work is not None
        self.db.connection.execute(
            "INSERT INTO run_validations VALUES (?,1,?,NULL,'digest','running',NULL)",
            (run_id, self.commit),
        )
        evidence = json.dumps({"reason": "check_running", "cleanup_confirmed": False})
        self.db.connection.execute(
            "INSERT INTO combined_check_results VALUES (?,0,'{}',?)",
            (run_id, evidence),
        )
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        records = [
            recovery.records.get(row[0])
            for row in self.db.connection.execute(
                "SELECT id FROM recovery_records WHERE resource_kind IN "
                "('run_validations','combined_check_results')"
            )
        ]
        for record in records:
            with self.assertRaisesRegex(ValueError, "cleanup remains unverified"):
                recovery.reconcile(record.id, record.revision)
        # The original live owner can finish cleanup; this grants no launch authority.
        coordinator.finish_work(work, cleanup_confirmed=True, at=test_storage.NOW)
        coordinator.finish_work(git_work, cleanup_confirmed=True, at=test_storage.NOW)
        # Git ownership/content verification is an independently tested read-only boundary.
        with patch(
            "ai_orchestrator.orchestration.reconciliation.inspect_integration",
            return_value={"validation": "incomplete_not_rerun"},
        ):
            for record in records:
                result = recovery.reconcile(record.id, record.revision)
                self.assertFalse(result.hold)
                self.assertEqual(result.cleanup, "confirmed")
                self.assertEqual(result.outcome, record.outcome)
        self.assertEqual(
            self.db.connection.execute("SELECT state FROM run_validations").fetchone()[0], "running"
        )
        self.assertEqual(
            self.db.connection.execute("SELECT evidence FROM combined_check_results").fetchone()[0],
            evidence,
        )
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM run_reports").fetchone()[0], 0
        )

    def test_offline_phase_four_graph_history_remains_readable_without_migration(self) -> None:
        coordinator, _ = self.graph(count=1)
        self.db.connection.executescript(
            PLANNING_DOWNGRADE + "DROP TABLE recovery_events; DROP TABLE recovery_records; "
            "DROP TABLE supervisor_instances; DROP TABLE startup_retries; DROP TABLE data_cleanup; "
            "DELETE FROM schema_migrations WHERE version>=10; PRAGMA user_version=9;"
        )
        with Database(self.db.state_dir, read_only=True) as database:
            with patch("subprocess.Popen", side_effect=AssertionError("offline client launch")):
                snapshot = inspect_run(Store(database), coordinator.run_id)
            self.assertEqual(database.connection.execute("PRAGMA user_version").fetchone()[0], 9)
            self.assertIn("scheduling", snapshot)

    def test_clarification_loss_cannot_restart_graph_and_new_submission_is_explicit(self) -> None:
        from ai_orchestrator.orchestration.clarification import Clarifications
        from ai_orchestrator.orchestration.coordinator import Coordinator, OwnershipError
        from ai_orchestrator.orchestration.submission import RunSpec, admit_submission

        spec = RunSpec.from_mapping(
            {
                "schema_version": 2,
                "goal": "Clarification recovery",
                "repository": str(self.repo),
                "base_revision": self.commit,
                "client_profile": "codex",
                "requirements": {"forced_cleanup": False},
                "tasks": [
                    {"key": "one", "brief": "Write result", "artifact_paths": ["result.txt"]}
                ],
            },
            base_dir=self.root,
        )
        admitted = admit_submission(spec, self.config, self.store, request_id=uuid4())
        coordinator = Coordinator(self.store, admitted.run.id, uuid4())
        coordinator.initialize(at=test_storage.NOW)
        clarification = Clarifications(coordinator)
        task_id = coordinator._tasks()[0].task.id
        request_id = clarification.request(task_id, "Which format?", at=test_storage.NOW)
        owner = uuid4()
        clarification.claim(request_id, owner, at=test_storage.NOW)
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        with self.assertRaises(ValueError):
            clarification.claim(request_id, uuid4(), at=test_storage.NOW)
        with self.assertRaises(ValueError):
            clarification.respond(request_id, owner, "must not store", at=test_storage.NOW)
        self.assertFalse((self.db.state_dir / "clarifications").exists())
        kinds = ("coordinator_requests", "tasks", "coordinators", "runs")
        for kind in kinds:
            for row in self.db.connection.execute(
                "SELECT id FROM recovery_records WHERE resource_kind=?", (kind,)
            ).fetchall():
                record = recovery.records.get(row[0])
                recovery.reconcile(record.id, record.revision)
        self.assertFalse(recovery.records.has_holds())
        with self.assertRaises((ValueError, OwnershipError)):
            coordinator.reserve_ready(at=test_storage.NOW)
        self.assertEqual(
            self.db.connection.execute("SELECT count(*) FROM dispatch_reservations").fetchone()[0],
            0,
        )
        fresh = admit_submission(spec, self.config, self.store, request_id=uuid4())
        self.assertNotEqual(admitted.run.id, fresh.run.id)
        new_owner = Coordinator(self.store, fresh.run.id, uuid4())
        new_owner.initialize(at=test_storage.NOW)
        self.assertFalse(new_owner.inspect()[2].cleanup_hold)
        self.assertEqual(len(new_owner.reserve_ready(at=test_storage.NOW)), 1)
