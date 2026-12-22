"""Graph presentation bounds, durable evidence and unmigrated offline history."""

import json
import sqlite3
import tempfile
import threading
import unittest
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import test_integration

from ai_orchestrator.domain.models import Run, RunLimits
from ai_orchestrator.orchestration.run_validation import RunValidator
from ai_orchestrator.storage.codec import encode
from ai_orchestrator.storage.database import Database, _initial_migration
from ai_orchestrator.storage.history import _bound_snapshot, inspect_run, list_runs
from ai_orchestrator.storage.repositories import Store


class HistoryTests(unittest.TestCase):
    def test_unicode_snapshot_bounds_disclose_omitted_evidence(self) -> None:
        snapshot: dict[str, object] = {
            "tasks": [{"brief": "\u202e" * 32768} for _ in range(64)],
            "run_reports": [{"path": "runs/report.json", "sha256": "a" * 64}],
            "last_event_id": 125,
        }
        _bound_snapshot(snapshot)
        self.assertLessEqual(len(json.dumps(snapshot, ensure_ascii=True).encode()), 240 * 1024)
        self.assertTrue(snapshot["omitted"])
        self.assertEqual(snapshot["last_event_id"], 125)
        self.assertTrue(snapshot["run_reports"])

    def test_unmigrated_history_inspection_does_not_write_or_add_graph_tables(self) -> None:
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            root.chmod(0o700)
            path = root / "state.sqlite3"
            run = Run(uuid4(), "historical run", RunLimits(1, 30, 4096), datetime.now(UTC))
            with sqlite3.connect(path) as connection:
                connection.executescript(_initial_migration())
                connection.execute("INSERT INTO schema_migrations VALUES (1,'fixture')")
                connection.execute("PRAGMA user_version=1")
                connection.execute(
                    "INSERT INTO runs VALUES (?,?,?)", (str(run.id), run.state, encode(run))
                )
            path.chmod(0o600)
            before = path.read_bytes()
            with Database(root, read_only=True) as db:
                store = Store(db)
                snapshot = inspect_run(store, run.id)
                self.assertNotIn("graph", snapshot)
                self.assertEqual(list_runs(store)[0]["counts"], {"tasks": {}, "sessions": {}})
                self.assertEqual(db.connection.execute("PRAGMA user_version").fetchone()[0], 1)
            self.assertEqual(before, path.read_bytes())


class GraphHistoryTests(test_integration.IntegrationFixture):
    def test_inspection_and_delivery_history_is_bounded_with_explicit_omissions(self) -> None:
        coordinator, dispatches = self.graph()
        self.accept(coordinator, dispatches[0], {"one.txt": b"one\n"})
        session = self.db.connection.execute(
            "SELECT id,attempt_id,task_id FROM sessions WHERE run_id=? LIMIT 1",
            (str(coordinator.run_id),),
        ).fetchone()
        self.assertIsNotNone(session)
        for _ in range(150):
            identifier = str(uuid4())
            self.db.connection.execute(
                "INSERT INTO inspection_requests "
                "(id,run_id,task_id,attempt_id,session_id,reason,evidence_cursor,status) "
                "VALUES (?,?,?,?,?,?,0,'closed')",
                (
                    identifier,
                    str(coordinator.run_id),
                    session["task_id"],
                    session["attempt_id"],
                    session["id"],
                    "reason" * 1000,
                ),
            )
            self.db.connection.execute(
                "INSERT INTO input_deliveries VALUES (?,?,?,'uncertain')",
                (identifier, session["id"], str(uuid4())),
            )
        snapshot = inspect_run(coordinator.store, coordinator.run_id)
        inspections = snapshot["inspection_requests"]
        deliveries = snapshot["input_deliveries"]
        omitted = snapshot["omitted"]
        assert isinstance(inspections, list) and isinstance(deliveries, list)
        assert isinstance(omitted, dict)
        self.assertEqual(len(inspections) + omitted["inspection_requests"], 150)
        self.assertEqual(len(deliveries) + omitted["input_deliveries"], 150)
        self.assertLessEqual(len(json.dumps(snapshot, ensure_ascii=True).encode()), 240 * 1024)

    def test_offline_graph_snapshot_includes_checkpoint_and_digest_bound_report(self) -> None:
        coordinator, dispatches = self.graph()
        self.accept(coordinator, dispatches[0], {"one.txt": b"one\n"})
        self.accept(coordinator, dispatches[1], {"two.txt": b"two\n"})
        self.integrate(coordinator)
        validator = RunValidator(coordinator, threading.Event())
        validator.validate()
        validator.publish()
        with Database(self.db.paths.root, read_only=True) as db:
            snapshot = inspect_run(Store(db), coordinator.run_id)
        self.assertTrue(snapshot["run_reports"])
        self.assertTrue(snapshot["integration_steps"])
        self.assertEqual(snapshot["unapplied_bundles"], [])
        self.assertEqual(snapshot["omitted"], {})
        self.assertIn('"state": "succeeded"', json.dumps(snapshot["scheduling"]))
