"""Crash cleanup exercises the production boundary with controlled engine replies."""

import hashlib
import json
import os
import shutil
import tempfile
from dataclasses import replace
from pathlib import Path
from unittest import TestCase, skipUnless
from unittest.mock import patch
from uuid import uuid4

import test_container
import test_integration
import test_storage

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.config import AppConfig, ClientSettings
from ai_orchestrator.domain.models import ContainerSettings, ProcessIdentity
from ai_orchestrator.orchestration.reconciliation import Reconciliation
from ai_orchestrator.orchestration.recovery_git import inspect_workspace
from ai_orchestrator.orchestration.workspaces import git
from ai_orchestrator.storage import codec
from ai_orchestrator.storage.paths import private_directory
from ai_orchestrator.storage.recovery import RecoveryRepository
from ai_orchestrator.transport.container import (
    AbandonedContainerScope,
    ContainerError,
    ContainerScope,
)
from ai_orchestrator.transport.process import abandoned_process_evidence


class AbandonedScopeTests(TestCase):
    def setUp(self) -> None:
        temporary = tempfile.TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.state = self.root / "state"
        self.directory = self.state / "containers" / str(uuid4())
        self.workspace = (
            self.state / "runs" / str(uuid4()) / "attempts" / str(uuid4()) / "workspace"
        )
        private_directory(self.directory)
        private_directory(self.workspace)
        self.live = test_container.SimulatedScope(self.directory)
        self.live.prepare(
            Invocation(Path(self.live.settings.client_executable), ("--version",), self.workspace)
        )
        self.live.calls.clear()

    def recover(self, saved_container_id: str | None = None) -> AbandonedContainerScope:
        return AbandonedContainerScope(
            self.live.executable,
            self.live.settings,
            self.directory,
            self.workspace,
            state_dir=self.state,
            expected_digest=hashlib.sha256(self.live.journal.read_bytes()).hexdigest(),
            saved_container_id=saved_container_id,
        )

    def engine(self, scope: AbandonedContainerScope) -> None:
        self.live._engine()
        if scope.engine_id != self.live.engine_id:
            raise ContainerError("changed engine")

    def cleanup(self, scope: AbandonedContainerScope) -> bool:
        with (
            patch.object(
                AbandonedContainerScope, "_engine", autospec=True, side_effect=self.engine
            ),
            patch.object(AbandonedContainerScope, "_run", side_effect=self.live._run),
        ):
            return scope.close()

    def write(self, **values: object) -> None:
        value = json.loads(self.live.journal.read_text())
        value.update(values)
        self.live.journal.write_text(json.dumps(value))

    def assert_no_removal(self) -> None:
        self.assertFalse(
            any(
                call[:2] in (("container", "rm"), ("container", "stop")) for call in self.live.calls
            )
        )

    def test_cleanup_preserves_journal_and_repeated_absence_is_safe(self) -> None:
        raw = self.live.journal.read_bytes()
        self.assertTrue(self.cleanup(self.recover()))
        self.assertTrue(self.cleanup(self.recover()))
        self.assertEqual(raw, self.live.journal.read_bytes())
        self.assertEqual(
            [c for c in self.live.calls if c[:2] == ("container", "rm")],
            [("container", "rm", "--force", test_container.CID)],
        )

    def test_crash_after_create_before_id_and_after_remove_before_completion(self) -> None:
        self.write(container_id=None, state="creating")
        scope = self.recover()
        self.assertTrue(self.cleanup(scope))
        self.assertTrue(self.cleanup(self.recover(saved_container_id=scope.container_id)))

    def test_partial_create_without_identity_and_absent_name_keeps_hold(self) -> None:
        self.write(container_id=None, state="creating")
        self.live.exists = False
        self.assertFalse(self.cleanup(self.recover()))
        self.assert_no_removal()

    def test_crash_after_stop_leaves_exact_owned_removal(self) -> None:
        state = self.live.item["State"]
        assert isinstance(state, dict)
        state["Running"] = False
        self.assertTrue(self.cleanup(self.recover()))
        self.assertFalse(any(c[:2] == ("container", "stop") for c in self.live.calls))

    def test_unavailable_changed_engine_foreign_labels_and_constraints_are_held(self) -> None:
        self.live.unavailable = True
        self.assertFalse(self.cleanup(self.recover()))
        self.live.unavailable = False
        self.write(engine_id="different-engine")
        self.assertFalse(self.cleanup(self.recover()))
        self.write(engine_id="controlled-engine")
        self.live.foreign = True
        self.assertFalse(self.cleanup(self.recover()))
        self.live.foreign = False
        host = self.live.item["HostConfig"]
        assert isinstance(host, dict)
        host["Privileged"] = True
        self.assertFalse(self.cleanup(self.recover()))
        self.assert_no_removal()

    def test_reused_name_different_id_never_removed(self) -> None:
        original = self.live._run

        def run(*arguments: str, timeout: float = 10) -> tuple[int, bytes]:
            if arguments[:2] == ("container", "ls"):
                return 0, b"c" * 64
            return original(*arguments, timeout=timeout)

        with patch.object(self.live, "_run", side_effect=run):
            self.assertFalse(self.cleanup(self.recover()))
        self.assert_no_removal()

    def test_identity_is_rechecked_before_removal(self) -> None:
        original = self.live._run
        inspected = 0

        def run(*arguments: str, timeout: float = 10) -> tuple[int, bytes]:
            nonlocal inspected
            if arguments[:2] == ("container", "inspect"):
                inspected += 1
                self.live.foreign = inspected > 1
            return original(*arguments, timeout=timeout)

        with patch.object(self.live, "_run", side_effect=run):
            self.assertFalse(self.cleanup(self.recover()))
        self.assert_no_removal()

    def test_invalid_private_schema_bindings_and_journal_substitution_fail_closed(self) -> None:
        raw = self.live.journal.read_bytes()
        for values in (
            {"version": 1},
            {"directory": "/foreign"},
            {"workspace": "/foreign"},
            {"socket": "/foreign.sock"},
            {"command_cleanup_uncertain": True},
            {"token": "malformed"},
            {"container_id": 123},
        ):
            self.live.journal.write_bytes(raw)
            self.write(**values)
            with self.assertRaises(ContainerError):
                self.recover()
        self.live.journal.write_bytes(raw)
        scope = self.recover()
        self.write(state="unresolved")
        self.assertFalse(self.cleanup(scope))
        self.live.journal.write_bytes(raw)
        os.chmod(self.live.journal, 0o644)
        with self.assertRaises(PermissionError):
            self.recover()
        self.assert_no_removal()

    def test_engine_loss_after_removal_does_not_confirm_absence(self) -> None:
        original = self.live._run

        def run(*arguments: str, timeout: float = 10) -> tuple[int, bytes]:
            result = original(*arguments, timeout=timeout)
            if arguments[:2] == ("container", "rm"):
                self.live.unavailable = True
            return result

        with patch.object(self.live, "_run", side_effect=run):
            self.assertFalse(self.cleanup(self.recover()))
        self.live.unavailable = False
        self.assertTrue(self.cleanup(self.recover()))


class CleanupRepositoryTests(test_storage.StorageFixture):
    def test_cleanup_intent_completion_and_second_crash_preserve_outcome(self) -> None:
        from ai_orchestrator.orchestration.workspaces import write_private_json

        scope = self.db.paths.directory(f"containers/{self.session.id}")
        write_private_json(scope / "scope.json", {"version": 1, "state": "creating"})
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        identity = self.db.connection.execute(
            "SELECT id FROM recovery_records WHERE resource_kind='container_journal'"
        ).fetchone()[0]
        original = recovery.records.get(identity)
        record = recovery.records.container_cleanup(
            original, supervisor_id=recovery.supervisor_id, at=test_storage.NOW.isoformat()
        )
        self.assertTrue(record.hold)
        self.assertEqual(record.outcome, original.outcome)
        # A second owner completes the saved intent, rather than overwriting interruption.
        restarted = Reconciliation(self.store, str(uuid4()))
        restarted.startup()
        result = restarted.records.container_cleanup(
            record,
            supervisor_id=restarted.supervisor_id,
            at=test_storage.NOW.isoformat(),
            verified={"absent": True},
        )
        self.assertFalse(result.hold)
        self.assertEqual(result.cleanup, "confirmed")
        self.assertEqual(result.outcome, original.outcome)
        self.assertEqual(
            restarted.records.container_cleanup(
                record,
                supervisor_id=restarted.supervisor_id,
                at=test_storage.NOW.isoformat(),
                verified={"absent": True},
            ),
            result,
        )
        self.assertTrue(restarted.records.has_holds())  # Other uncertainty is not waived.
        self.assertEqual(self.store.attempts.get(self.ref.attempt_id), self.attempt)

    def test_native_reused_pid_never_grants_signalling_or_descendant_absence(self) -> None:
        identity = ProcessIdentity(123, 123, 123, "old", process_start="1")
        with (
            patch("ai_orchestrator.transport.process.process_start", return_value="2"),
            patch(
                "os.killpg", side_effect=AssertionError("persisted PIDs must never be signalled")
            ),
        ):
            evidence = abandoned_process_evidence(identity)
        self.assertTrue(evidence["pid_reused"])
        self.assertIsNone(evidence["descendants_absent"])


class BoundCleanupTests(test_storage.StorageFixture):
    def test_exact_cleanup_and_repeated_revision_have_one_effect(self) -> None:
        live, config = self.setup_scope()
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        row = self.db.connection.execute(
            "SELECT id FROM recovery_records WHERE resource_kind='container_journal'"
        ).fetchone()
        record = recovery.records.get(row[0])

        def engine(scope: AbandonedContainerScope) -> None:
            live._engine()
            if scope.engine_id != live.engine_id:
                raise ContainerError("engine changed")

        with (
            patch.object(AbandonedContainerScope, "_engine", autospec=True, side_effect=engine),
            patch.object(AbandonedContainerScope, "_run", side_effect=live._run),
        ):
            result = recovery.reconcile(record.id, record.revision, config=config)
        self.assertFalse(result.hold)
        self.assertEqual(result.cleanup, "confirmed")
        self.assertEqual(result.outcome, record.outcome)
        with patch.object(AbandonedContainerScope, "_run", side_effect=AssertionError("replay")):
            self.assertEqual(recovery.reconcile(record.id, record.revision, config=config), result)
        self.assertEqual(sum(call[:2] == ("container", "rm") for call in live.calls), 1)
        self.assertTrue(recovery.records.has_holds())

    def setup_scope(self) -> tuple[test_container.SimulatedScope, AppConfig]:
        workspace = self.db.paths.directory(
            f"runs/{self.ref.run_id}/attempts/{self.ref.attempt_id}/workspace"
        )
        self.workspace = replace(self.workspace, path=workspace)
        scope = test_container.SimulatedScope(
            self.db.paths.directory("containers") / str(self.session.id)
        )
        self.profile = replace(
            self.profile, executable=scope.executable.resolve(), container=scope.settings
        )
        self.db.connection.execute(
            "UPDATE client_profiles SET payload=? WHERE id=?",
            (codec.encode(self.profile), str(self.profile.id)),
        )
        self.db.connection.execute(
            "UPDATE workspaces SET path=?,payload=? WHERE id=?",
            (str(workspace), codec.encode(self.workspace), str(self.workspace.id)),
        )
        client = ClientSettings(
            self.profile.id,
            self.profile.name,
            str(self.profile.executable),
            self.profile.tested_versions,
            self.profile.capabilities,
            self.profile.sandbox,
            container=self.profile.container,
        )
        scope.prepare(Invocation(Path(scope.settings.client_executable), ("--version",), workspace))
        scope.calls.clear()
        return scope, AppConfig(self.db.state_dir, self.root, clients=(client,))

    def test_owner_cleanup_second_crash_and_durable_intent_precede_engine_mutation(self) -> None:
        live, config = self.setup_scope()
        # A state path through an existing parent alias still binds canonical paths.
        alias = self.root / "alias"
        alias.symlink_to(self.root, target_is_directory=True)
        self.db.state_dir = alias / "state"
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        original = RecoveryRepository.container_cleanup

        def engine(scope: AbandonedContainerScope) -> None:
            live._engine()
            if scope.engine_id != live.engine_id:
                raise ContainerError("engine changed")

        def run(*arguments: str, timeout: float = 10) -> tuple[int, bytes]:
            self.assertFalse(self.db.connection.in_transaction)
            if arguments[:2] in (("container", "stop"), ("container", "rm")):
                row = self.db.connection.execute(
                    "SELECT evidence FROM recovery_records WHERE resource_kind='container_journal'"
                ).fetchone()
                self.assertIn("cleanup_intent", json.loads(row[0]))
            return live._run(*arguments, timeout=timeout)

        def crash(repository: RecoveryRepository, *args: object, **kwargs: object) -> object:
            if kwargs.get("verified"):
                raise RuntimeError("crash after removal")
            return original(repository, *args, **kwargs)  # type: ignore[arg-type]

        with (
            patch.object(AbandonedContainerScope, "_engine", autospec=True, side_effect=engine),
            patch.object(AbandonedContainerScope, "_run", side_effect=run),
        ):
            with patch.object(RecoveryRepository, "container_cleanup", crash):
                with self.assertRaisesRegex(RuntimeError, "crash after removal"):
                    recovery.reconcile_containers(config)
            restarted = Reconciliation(self.store, str(uuid4()))
            restarted.startup()
            restarted.reconcile_containers(config)
            with patch.object(
                AbandonedContainerScope, "_run", side_effect=AssertionError("already reconciled")
            ):
                restarted.reconcile_containers(config)
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='container_journal'"
        ).fetchone()
        self.assertFalse(row["hold"])
        self.assertEqual(row["cleanup"], "confirmed")
        self.assertEqual(row["outcome"], "unresolved")
        self.assertTrue(restarted.records.has_holds())
        self.assertEqual(sum(call[:2] == ("container", "rm") for call in live.calls), 1)

    def test_configuration_drift_and_database_binding_mismatch_never_contact_engine(self) -> None:
        live, config = self.setup_scope()
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        changed = replace(
            config.clients[0], container=replace(live.settings, socket=Path("/foreign.sock"))
        )
        with patch.object(
            AbandonedContainerScope, "_run", side_effect=AssertionError("foreign scope")
        ):
            recovery.reconcile_containers(replace(config, clients=(changed,)))
            changed_workspace = replace(self.workspace, path=self.root / "foreign")
            self.db.connection.execute(
                "UPDATE workspaces SET payload=? WHERE id=?",
                (codec.encode(changed_workspace), str(self.workspace.id)),
            )
            recovery.reconcile_containers(config)
        self.assertTrue(recovery.records.has_holds())
        self.assertFalse(live.calls)


@skipUnless(
    os.environ.get("AI_ORCHESTRATOR_CONTAINER_IMAGE"), "opt-in local container image required"
)
class NativeAbandonedCleanupTests(test_storage.StorageFixture):
    def test_abandoned_running_scope_is_removed_and_unrelated_scope_survives(self) -> None:
        engine = shutil.which("docker")
        assert engine is not None
        settings = ContainerSettings(
            os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"],
            Path(os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]),
            "/usr/local/bin/python3",
        )
        workspace = self.db.paths.directory(
            f"runs/{self.ref.run_id}/attempts/{self.ref.attempt_id}/workspace"
        )
        self.workspace = replace(self.workspace, path=workspace)
        self.profile = replace(self.profile, executable=Path(engine).resolve(), container=settings)
        self.db.connection.execute(
            "UPDATE client_profiles SET payload=? WHERE id=?",
            (codec.encode(self.profile), str(self.profile.id)),
        )
        self.db.connection.execute(
            "UPDATE workspaces SET path=?,payload=? WHERE id=?",
            (str(workspace), codec.encode(self.workspace), str(self.workspace.id)),
        )
        client = ClientSettings(
            self.profile.id,
            self.profile.name,
            str(self.profile.executable),
            self.profile.tested_versions,
            self.profile.capabilities,
            self.profile.sandbox,
            container=settings,
        )
        config = AppConfig(self.db.state_dir, self.root, clients=(client,))
        other = self.root / "other-workspace"
        other.mkdir(mode=0o700)
        scopes = []
        for directory, mounted in (
            (self.db.paths.directory("containers") / str(self.session.id), workspace),
            (self.root / "unrelated-scope", other),
        ):
            scope = ContainerScope(Path(engine).resolve(), settings, directory)
            self.addCleanup(scope.close)
            scope.prepare(
                Invocation(
                    Path(settings.client_executable),
                    ("-I", "-B", "-c", "import time; time.sleep(60)"),
                    mounted,
                )
            )
            self.assertEqual(scope._run("container", "start", str(scope.container_id))[0], 0)
            scopes.append(scope)
        owned, unrelated = scopes

        def running(scope: ContainerScope) -> bytes:
            return unrelated._run(
                "container", "ls", "--quiet", "--no-trunc", "--filter", f"id={scope.container_id}"
            )[1].strip()

        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        row = self.db.connection.execute(
            "SELECT id FROM recovery_records WHERE resource_kind='container_journal'"
        ).fetchone()
        record = recovery.records.get(row[0])
        self.assertTrue(record.hold)
        result = recovery.reconcile(record.id, record.revision, config=config)
        self.assertFalse(result.hold)
        self.assertEqual(result.cleanup, "confirmed")
        self.assertEqual(running(owned), b"")
        self.assertEqual(running(unrelated), str(unrelated.container_id).encode())


class GitRecoveryTests(test_integration.IntegrationFixture):
    def test_partial_integration_is_inspected_without_repair_or_acceptance(self) -> None:
        coordinator, _ = self.graph(count=1)
        run_id = str(coordinator.run_id)
        root = self.db.paths.directory(f"runs/{run_id}/integration/workspace")
        branch = f"ai-orchestrator/integration/{run_id}/{uuid4()}"
        git(root, "init", "--quiet", "--template=")
        git(root, "fetch", "--quiet", "--", str(self.repo), self.commit)
        git(root, "checkout", "--quiet", "-b", branch, self.commit)
        self.db.connection.execute(
            "INSERT INTO integrations VALUES (?,1,?,?,?,?,'running',0,NULL)",
            (run_id, str(root), branch, self.commit, self.commit),
        )
        (root / "partial.txt").write_text("preserve this partial work")
        source = self.snapshot_source()
        index = (root / ".git" / "index").read_bytes()
        recovery = Reconciliation(self.store, str(uuid4()))
        recovery.startup()
        recovery.inspect_git_effects()
        row = self.db.connection.execute(
            "SELECT * FROM recovery_records WHERE resource_kind='integrations'"
        ).fetchone()
        evidence = json.loads(row["evidence"])["git_verification"]
        self.assertEqual(evidence["classification"], "recorded_checkpoint_retained")
        self.assertTrue(evidence["dirty"])
        self.assertTrue(row["hold"])
        self.assertEqual(row["outcome"], "interrupted")
        self.assertEqual(index, (root / ".git" / "index").read_bytes())
        self.assertEqual(source, self.snapshot_source())
        self.assertEqual((root / "partial.txt").read_text(), "preserve this partial work")
        recovery.inspect_git_effects()
        self.assertEqual(
            row,
            self.db.connection.execute(
                "SELECT * FROM recovery_records WHERE id=?", (row["id"],)
            ).fetchone(),
        )
        git(root, "branch", "other")
        git(root, "symbolic-ref", "HEAD", "refs/heads/other")
        recovery.inspect_git_effects()
        saved = json.loads(recovery.records.get(row["id"]).evidence)["git_verification"]
        self.assertEqual(saved["classification"], "ownership_or_content_unverified")
        self.assertTrue(recovery.records.get(row["id"]).hold)

    def test_owned_worker_worktree_is_retained_and_foreign_branch_is_unverified(self) -> None:
        coordinator, dispatches = self.graph(count=1)
        root = self.accept(coordinator, dispatches[0], {"tracked.txt": b"partial worker edit"})
        attempt = self.store.attempts.get(dispatches[0].attempt_id)
        workspace = self.store.workspaces.get(attempt.workspace_id)
        source = self.snapshot_source()
        evidence = inspect_workspace(self.store, str(workspace.id))
        self.assertEqual(evidence["classification"], "owned_worktree_retained_effects_unaccepted")
        self.assertTrue(evidence["dirty"])
        self.assertEqual(source, self.snapshot_source())
        self.assertEqual((root / "tracked.txt").read_text(), "partial worker edit")
        git(root, "branch", "foreign")
        git(root, "symbolic-ref", "HEAD", "refs/heads/foreign")
        with self.assertRaises(ValueError):
            inspect_workspace(self.store, str(workspace.id))
