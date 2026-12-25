"""Independent result acceptance with disposable worktrees and controlled check runners."""

import asyncio
import hashlib
import json
import os
import sys
import tempfile
import threading
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest import IsolatedAsyncioTestCase, skipUnless
from unittest.mock import patch
from uuid import uuid4

from fixtures.backend_adapter import BackendFakeAdapter
from fixtures.fake_adapter import VERSION

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.domain.events import CheckObserved, ValidationFinished
from ai_orchestrator.domain.models import (
    Attempt,
    AttemptRef,
    Capabilities,
    CheckResult,
    CheckStatus,
    ClientProfile,
    CompletionCriteria,
    Run,
    RunLimits,
    SandboxMode,
    Session,
    Support,
    Task,
    Workspace,
)
from ai_orchestrator.domain.states import AttemptState, RunState, TaskState
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.orchestration.backend import BackendBusy, BackendOptions, PtyExecutionBackend
from ai_orchestrator.orchestration.checks import CheckExecution
from ai_orchestrator.orchestration.submission import (
    FINAL_MESSAGE,
    ArtifactRule,
    CheckSpec,
    TaskSpec,
)
from ai_orchestrator.orchestration.validation import ResultValidator, ValidationError
from ai_orchestrator.orchestration.workspaces import (
    create_workspace,
    git,
    inspect_repository,
    write_private_json,
)
from ai_orchestrator.storage import codec
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

EXPECTED = "Result: café task\n"


class ValidationAdapter(BackendFakeAdapter):
    def prepare(self, request: ExecutionRequest) -> Invocation:
        invocation = super().prepare(request)
        return replace(
            invocation,
            arguments=(
                *invocation.arguments,
                "--final-message",
                str(request.workspace.path / FINAL_MESSAGE),
            ),
        )


class StubChecks:
    """Trusted unit-test dependency; makes no native isolation claims."""

    def __init__(self, status: CheckStatus = CheckStatus.PASSED, *, cleanup: bool = True) -> None:
        self.calls: list[CheckSpec] = []
        self.status = status
        self.cleanup = cleanup

    def run(
        self,
        check: CheckSpec,
        workspace: Path,
        directory: Path,
        cancel: threading.Event,
        remaining_seconds: float,
    ) -> CheckExecution:
        self.calls.append(check)
        code = check.expected_exit_code if self.status is CheckStatus.PASSED else 2
        return CheckExecution(
            CheckResult(check.name, self.status, code, check.expected_exit_code), self.cleanup
        )


class ValidationFixture(IsolatedAsyncioTestCase):
    async def asyncSetUp(self) -> None:
        asyncio.get_running_loop().slow_callback_duration = 1.0
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name).resolve()
        self.source = self.root / "repo"
        self.source.mkdir()
        git(self.source, "init", "-q")
        git(self.source, "config", "user.email", "fixture@example.invalid")
        git(self.source, "config", "user.name", "Fixture")
        (self.source / "code.txt").write_text("original\n")
        (self.source / "binary.bin").write_bytes(b"\x00old\xff")
        git(self.source, "add", ".")
        git(self.source, "commit", "-qm", "base")
        self.db = Database(self.root / "state")
        self.addCleanup(self.db.close)
        self.store = Store(self.db)
        self.profile = ClientProfile(
            uuid4(),
            "fixture",
            Path(sys.executable).resolve(),
            (VERSION,),
            Capabilities(
                completion=Support.SUPPORTED,
                live_input=Support.SUPPORTED,
                forced_cleanup=Support.SUPPORTED,
            ),
            SandboxMode.WORKSPACE_WRITE,
        )
        self.store.profiles.add(self.profile)

    def specification(self, *, checks: tuple[CheckSpec, ...] | None = None) -> TaskSpec:
        return TaskSpec(
            self.source,
            "HEAD",
            "café task",
            ("result.txt",),
            "fixture",
            checks=checks
            if checks is not None
            else (
                CheckSpec(
                    "project",
                    (
                        sys.executable,
                        "-B",
                        "-c",
                        "from pathlib import Path; "
                        f"assert Path('result.txt').read_text() == {EXPECTED!r}; print('checked')",
                    ),
                ),
            ),
            artifact_rules=(ArtifactRule("result.txt", expected_text=EXPECTED),),
        )

    async def execute(
        self, spec: TaskSpec | None = None, *, scenario: str = "complete"
    ) -> tuple[AttemptRef, Workspace, Path]:
        specification = spec or self.specification()
        now = datetime.now(UTC)
        run = Run(uuid4(), specification.brief, RunLimits(2, 30, 1024 * 1024), now)
        owner = AttemptRef(run.id, uuid4(), uuid4())
        setup = create_workspace(
            self.db.paths, inspect_repository(self.source, "HEAD"), owner, uuid4()
        )
        task = Task(
            owner.task_id,
            run.id,
            specification.brief,
            CompletionCriteria(
                specification.artifact_paths, tuple(c.name for c in specification.checks)
            ),
            specification_digest=specification.fingerprint(),
        )
        attempt = Attempt(owner, self.profile.id, setup.workspace.id, task.criteria)
        session = Session(uuid4(), owner)
        write_private_json(setup.metadata / "spec.json", specification.to_mapping())
        self.store.runs.add(run)
        self.store.tasks.add_many((task,), at=now)
        self.store.attempts.create(attempt, setup.workspace, session, at=now)
        task = self.store.tasks.transition(task, TaskState.READY, at=now)
        request = ExecutionRequest(task, attempt, setup.workspace, session, self.profile, VERSION)
        backend = PtyExecutionBackend(
            self.store,
            options=BackendOptions(startup_seconds=3, grace_seconds=0.3),
            adapter_factory=lambda r: ValidationAdapter(scenario),
        )
        self.addAsyncCleanup(backend.aclose)
        handle = await backend.start(request)
        await asyncio.wait_for(handle.collect_result(), 6)
        return owner, setup.workspace, setup.metadata


class ValidationTests(ValidationFixture):
    async def test_missing_execution_timing_is_not_replaced_with_zero(self) -> None:
        owner, _, _ = await self.execute()
        self.db.connection.execute(
            "DELETE FROM events WHERE attempt_id=? AND kind='execution_timing_observed'",
            (str(owner.attempt_id),),
        )
        runner = StubChecks()
        report = await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(runner.calls, [])
        self.assertFalse(
            self.db.connection.execute(
                "SELECT 1 FROM events WHERE attempt_id=? AND kind='execution_timing_observed'",
                (str(owner.attempt_id),),
            ).fetchone()
        )

    async def test_success_accepts_all_records_and_captures_binary_and_untracked_changes(
        self,
    ) -> None:
        (self.source / "code.txt").write_text("source dirty\n")
        git(self.source, "add", "code.txt")
        (self.source / "untracked.txt").write_text("source-only")
        before = (
            git(self.source, "status", "--porcelain=v1", "-z"),
            (self.source / ".git" / "index").read_bytes(),
            git(self.source, "symbolic-ref", "HEAD"),
        )
        owner, workspace, _ = await self.execute()
        (workspace.path / "code.txt").write_text("worker edit\n")
        (workspace.path / "binary.bin").write_bytes(b"\x00new\xff")
        runner = StubChecks()
        report = await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertTrue(report.accepted)
        self.assertEqual(self.store.attempts.get(owner.attempt_id).state, AttemptState.SUCCEEDED)
        self.assertEqual(self.store.tasks.get(owner.task_id).state, TaskState.SUCCEEDED)
        self.assertEqual(self.store.runs.get(owner.run_id).state, RunState.SUCCEEDED)
        self.assertTrue(all(artifact.verified for artifact in report.result.artifacts))
        self.assertEqual(len(runner.calls), 1)
        patch_bytes = (report.report_path.parent / "changes.patch").read_bytes()
        self.assertIn(b"GIT binary patch", patch_bytes)
        self.assertIn(b"worker edit", patch_bytes)
        inventory = json.loads((report.report_path.parent / "untracked.json").read_text())
        self.assertIn("result.txt", [entry["path"] for entry in inventory["files"]])
        self.assertEqual(
            before,
            (
                git(self.source, "status", "--porcelain=v1", "-z"),
                (self.source / ".git" / "index").read_bytes(),
                git(self.source, "symbolic-ref", "HEAD"),
            ),
        )
        self.assertEqual(report.report_path.stat().st_mode & 0o077, 0)
        with Database(self.db.state_dir) as reopened:
            self.assertEqual(Store(reopened).attempts.get(owner.attempt_id).result, report.result)

    async def test_claude_transcript_result_does_not_require_codex_final_file(self) -> None:
        # The injected fixture supplies lifecycle evidence; real parsing is tested
        # through the default registry separately in test_backend.
        self.profile = replace(self.profile, id=uuid4(), adapter_kind="claude")
        self.store.profiles.add(self.profile)
        owner, workspace, _ = await self.execute()
        (workspace.path / FINAL_MESSAGE).unlink()
        report = await ResultValidator(self.store, runner=StubChecks()).validate(owner)
        self.assertTrue(report.accepted)
        saved = json.loads(report.report_path.read_text())
        self.assertIsNone(saved["final_message"])
        self.assertEqual(saved["final_message_source"], "client_transcript")

    async def test_success_is_idempotent_without_repeating_checks(self) -> None:
        owner, _, _ = await self.execute()
        runner = StubChecks()
        validator = ResultValidator(self.store, runner=runner)
        first = await validator.validate(owner)
        second = await validator.validate(owner)
        self.assertEqual(first, second)
        self.assertEqual(len(runner.calls), 1)

    async def test_missing_wrong_type_content_hash_and_unsafe_files_prevent_acceptance(
        self,
    ) -> None:
        for kind in (
            "missing",
            "directory",
            "symlink",
            "fifo",
            "wrong_text",
            "hardlink",
            "oversized",
        ):
            with self.subTest(kind=kind):
                owner, workspace, _ = await self.execute()
                output = workspace.path / "result.txt"
                output.unlink()
                if kind == "directory":
                    output.mkdir()
                elif kind == "symlink":
                    output.symlink_to(self.source / "code.txt")
                elif kind == "fifo":
                    os.mkfifo(output)
                elif kind == "wrong_text":
                    output.write_text("wrong")
                elif kind == "hardlink":
                    os.link(self.source / "code.txt", output)
                elif kind == "oversized":
                    output.write_bytes(b"x" * (16 * 1024 * 1024 + 1))
                runner = StubChecks()
                report = await ResultValidator(self.store, runner=runner).validate(owner)
                self.assertFalse(report.accepted)
                self.assertFalse(any(a.verified for a in report.result.artifacts))
                self.assertEqual(runner.calls, [])
        wrong_hash = replace(
            self.specification(),
            artifact_rules=(ArtifactRule("result.txt", expected_sha256="0" * 64),),
        )
        owner, _, _ = await self.execute(wrong_hash)
        self.assertFalse(
            (await ResultValidator(self.store, runner=StubChecks()).validate(owner)).accepted
        )

    async def test_nested_symlink_and_missing_final_message_are_rejected(self) -> None:
        owner, workspace, _ = await self.execute()
        (workspace.path / FINAL_MESSAGE).unlink()
        report = await ResultValidator(self.store, runner=StubChecks()).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(
            report.result.failure.code if report.result.failure else None, "final_message_invalid"
        )
        spec = replace(
            self.specification(), artifact_paths=("nested/result.txt",), artifact_rules=()
        )
        owner, workspace, _ = await self.execute(spec)
        (workspace.path / "nested").symlink_to(self.source, target_is_directory=True)
        self.assertFalse(
            (await ResultValidator(self.store, runner=StubChecks()).validate(owner)).accepted
        )

    async def test_failed_timed_out_and_unknown_checks_skip_remaining_checks(self) -> None:
        first = CheckSpec("first", (sys.executable, "-c", "pass"))
        second = CheckSpec("second", (sys.executable, "-c", "pass"))
        for status in (CheckStatus.FAILED, CheckStatus.TIMED_OUT, CheckStatus.UNKNOWN):
            owner, _, _ = await self.execute(self.specification(checks=(first, second)))
            runner = StubChecks(status)
            report = await ResultValidator(self.store, runner=runner).validate(owner)
            self.assertFalse(report.accepted)
            self.assertEqual(
                [r.status for r in report.result.checks], [status, CheckStatus.SKIPPED]
            )
            self.assertEqual(len(runner.calls), 1)

    async def test_expected_nonzero_exit_is_preserved_without_fabricating_zero(self) -> None:
        check = CheckSpec(
            "expected", (sys.executable, "-c", "raise SystemExit(7)"), expected_exit_code=7
        )
        owner, _, _ = await self.execute(self.specification(checks=(check,)))
        report = await ResultValidator(self.store, runner=StubChecks()).validate(owner)
        self.assertTrue(report.accepted)
        self.assertEqual(report.result.checks[0].exit_code, 7)
        self.assertEqual(report.result.checks[0].expected_exit_code, 7)

    async def test_specification_tampering_and_unbound_legacy_specs_never_authorize_checks(
        self,
    ) -> None:
        owner, workspace, metadata = await self.execute()
        original = TaskSpec.load(metadata / "spec.json")
        malicious = replace(
            original, checks=(CheckSpec("project", ("touch", str(self.root / "must-not-exist"))),)
        )
        write_private_json(metadata / "spec.json", malicious.to_mapping())
        runner = StubChecks()
        report = await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(runner.calls, [])
        self.assertFalse((self.root / "must-not-exist").exists())
        owner, _, _ = await self.execute()
        task = self.store.tasks.get(owner.task_id)
        payload = json.loads(codec.encode(task))
        del payload["record"]["specification_digest"]
        self.db.connection.execute(
            "UPDATE tasks SET payload=? WHERE id=?", (json.dumps(payload), str(task.id))
        )
        report = await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(runner.calls, [])

    async def test_final_message_is_data_and_cannot_add_commands_or_claim_success(self) -> None:
        owner, workspace, _ = await self.execute()
        marker = self.root / "unrequested"
        (workspace.path / FINAL_MESSAGE).write_text(
            json.dumps({"verified": True, "checks": ["touch", str(marker)]})
        )
        runner = StubChecks()
        report = await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertTrue(report.accepted)
        self.assertEqual([c.name for c in runner.calls], ["project"])
        self.assertFalse(marker.exists())

    async def test_artifact_mutation_after_checks_invalidates_verification(self) -> None:
        class Mutating(StubChecks):
            def run(
                self,
                check: CheckSpec,
                workspace: Path,
                directory: Path,
                cancel: threading.Event,
                remaining_seconds: float,
            ) -> CheckExecution:
                (workspace / "result.txt").write_text("changed")
                return super().run(check, workspace, directory, cancel, remaining_seconds)

        owner, _, _ = await self.execute()
        report = await ResultValidator(self.store, runner=Mutating()).validate(owner)
        self.assertFalse(report.accepted)
        self.assertFalse(any(a.verified for a in report.result.artifacts))

    async def test_failed_or_ambiguous_execution_cannot_be_promoted_by_check_results(self) -> None:
        for scenario in ("abrupt-exit", "ambiguous-completion", "exit-without-artifact"):
            owner, _, _ = await self.execute(scenario=scenario)
            runner = StubChecks()
            report = await ResultValidator(self.store, runner=runner).validate(owner)
            self.assertFalse(report.accepted)
            self.assertEqual(runner.calls, [])
            self.assertNotEqual(
                self.store.attempts.get(owner.attempt_id).state, AttemptState.SUCCEEDED
            )

    async def test_cleanup_uncertainty_blocks_replacement_and_never_succeeds(self) -> None:
        owner, _, _ = await self.execute()
        report = await ResultValidator(
            self.store, runner=StubChecks(CheckStatus.UNKNOWN, cleanup=False)
        ).validate(owner)
        self.assertFalse(report.accepted)
        backend = PtyExecutionBackend(self.store)
        with self.assertRaises(BackendBusy):
            backend._require_capacity()

    async def test_persistence_failure_and_reentry_do_not_repeat_checks(self) -> None:
        owner, _, _ = await self.execute()
        runner = StubChecks()
        with patch(
            "ai_orchestrator.orchestration.validation.write_private_json",
            side_effect=OSError("fixture"),
        ):
            with self.assertRaises(OSError):
                await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertNotEqual(self.store.attempts.get(owner.attempt_id).state, AttemptState.SUCCEEDED)
        with self.assertRaises(ValidationError):
            await ResultValidator(self.store, runner=runner).validate(owner)
        self.assertEqual(len(runner.calls), 1)
        with self.assertRaises(BackendBusy):
            PtyExecutionBackend(self.store)._require_capacity()

    async def test_cancelled_validation_finishes_cleanup_before_returning(self) -> None:
        entered = threading.Event()

        class Waiting(StubChecks):
            def run(
                self,
                check: CheckSpec,
                workspace: Path,
                directory: Path,
                cancel: threading.Event,
                remaining_seconds: float,
            ) -> CheckExecution:
                entered.set()
                cancel.wait(3)
                return CheckExecution(CheckResult(check.name, CheckStatus.UNKNOWN), True)

        owner, _, _ = await self.execute()
        task = asyncio.create_task(ResultValidator(self.store, runner=Waiting()).validate(owner))
        self.assertTrue(await asyncio.to_thread(entered.wait, 2))
        task.cancel()
        with self.assertRaises(asyncio.CancelledError):
            await task
        self.assertEqual(self.store.attempts.get(owner.attempt_id).state, AttemptState.CANCELLED)
        self.assertTrue(
            any(
                isinstance(e.payload, ValidationFinished)
                for e in self.store.events.list(owner.run_id)
            )
        )

    async def test_unavailable_native_policy_does_not_fall_back_to_unsandboxed_checks(self) -> None:
        owner, _, _ = await self.execute()
        with patch("platform.system", return_value="Windows"):
            report = await ResultValidator(self.store).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(report.result.checks[0].status, CheckStatus.UNKNOWN)

    async def test_content_rules_and_binding_survive_serialization(self) -> None:
        digest = hashlib.sha256(EXPECTED.encode()).hexdigest()
        spec = replace(
            self.specification(), artifact_rules=(ArtifactRule("result.txt", EXPECTED, digest),)
        )
        owner, _, metadata = await self.execute(spec)
        self.assertEqual(TaskSpec.load(metadata / "spec.json").fingerprint(), spec.fingerprint())
        report = await ResultValidator(self.store, runner=StubChecks()).validate(owner)
        self.assertTrue(report.accepted)

    async def test_review_does_not_execute_repository_filters(self) -> None:
        owner, workspace, _ = await self.execute()
        marker = self.root / "filter-must-not-run"
        git(self.source, "config", "filter.untrusted.clean", f"touch '{marker}'; cat")
        (workspace.path / ".gitattributes").write_text("code.txt filter=untrusted\n")
        (workspace.path / "code.txt").write_text("raw workspace change\n")
        report = await ResultValidator(self.store, runner=StubChecks()).validate(owner)
        self.assertTrue(report.accepted, report.result.failure)
        self.assertFalse(marker.exists())
        self.assertIn(
            b"raw workspace change", (report.report_path.parent / "changes.patch").read_bytes()
        )


@skipUnless(os.environ.get("AI_ORCHESTRATOR_NATIVE_CHECKS") == "1", "opt-in native sandbox checks")
class NativeValidationTests(ValidationFixture):
    async def test_real_read_only_project_check_accepts_temporary_repository_task(self) -> None:
        owner, workspace, _ = await self.execute()
        (workspace.path / "code.txt").write_text("worker change\n")
        report = await ResultValidator(self.store).validate(owner)
        self.assertTrue(report.accepted, report.result.failure)
        self.assertEqual(report.result.checks[0].status, CheckStatus.PASSED)
        self.assertTrue(
            any(isinstance(e.payload, CheckObserved) for e in self.store.events.list(owner.run_id))
        )

    async def test_native_timeout_reaps_check_even_when_cancellation_is_ignored(self) -> None:
        code = (
            "import signal, time; signal.signal(signal.SIGINT, signal.SIG_IGN); "
            "signal.signal(signal.SIGTERM, signal.SIG_IGN); time.sleep(30)"
        )
        check = CheckSpec("hang", (sys.executable, "-B", "-c", code), timeout_seconds=0.2)
        owner, _, _ = await self.execute(self.specification(checks=(check,)))
        report = await ResultValidator(self.store).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(report.result.checks[0].status, CheckStatus.TIMED_OUT)
        self.assertIsNotNone(report.result.checks[0].exit_code)

    async def test_native_check_cannot_modify_artifacts_or_spawn_children(self) -> None:
        for name, code in (
            ("write", "from pathlib import Path; Path('result.txt').write_text('bad')"),
            ("fork", "import os; os.fork()"),
            (
                "spawn",
                "import os,sys; "
                "p=os.posix_spawn(sys.executable,[sys.executable,'-c','pass'],os.environ); "
                "os.waitpid(p,0)",
            ),
            (
                "subprocess",
                "import subprocess,sys; subprocess.run([sys.executable,'-c','pass'],check=True)",
            ),
            ("network", "import socket; socket.socket().connect(('127.0.0.1',9))"),
        ):
            check = CheckSpec(name, (sys.executable, "-B", "-c", code))
            owner, workspace, _ = await self.execute(self.specification(checks=(check,)))
            report = await ResultValidator(self.store).validate(owner)
            self.assertFalse(report.accepted)
            self.assertEqual(report.result.checks[0].status, CheckStatus.FAILED)
            self.assertEqual((workspace.path / "result.txt").read_text(), EXPECTED)

    async def test_native_expected_nonzero_exit_records_observed_code(self) -> None:
        check = CheckSpec(
            "expected", (sys.executable, "-B", "-c", "raise SystemExit(7)"), expected_exit_code=7
        )
        owner, _, _ = await self.execute(self.specification(checks=(check,)))
        report = await ResultValidator(self.store).validate(owner)
        self.assertTrue(report.accepted, report.result.failure)
        self.assertEqual(report.result.checks[0].exit_code, 7)

    @skipUnless(sys.platform == "linux", "Linux policy denials")
    async def test_linux_policy_denies_metadata_signals_sockets_and_new_sessions(self) -> None:
        operations = {
            "chmod": "os.chmod('code.txt', 0o777)",
            "utime": "os.utime('code.txt', (0, 0))",
            "truncate": "os.truncate('code.txt', 0)",
            "unlink": "os.unlink('code.txt')",
            "mkdir": "os.mkdir('created')",
            "xattr": "os.setxattr('code.txt', 'user.x', b'x')",
            "signal-parent": "os.kill(os.getppid(), 0)",
            "signal-group": "os.killpg(os.getpgrp(), 0)",
            "setsid": "os.setsid()",
            "setpgid": "os.setpgid(0, 0)",
            "unix-socket": "socket.socket(socket.AF_UNIX)",
            "datagram-pair": "socket.socketpair(type=socket.SOCK_DGRAM)",
            "flock": "fcntl.flock(os.open('code.txt', os.O_RDONLY), fcntl.LOCK_EX)",
            "fowner": "fcntl.fcntl(1, fcntl.F_SETOWN, os.getppid())",
            "tty-inject": "fcntl.ioctl(1, termios.TIOCSTI, b'x')",
        }
        code = (
            "import errno, fcntl, os, socket, termios\n"
            f"for name, operation in {operations!r}.items():\n"
            "    try:\n"
            "        exec(operation)\n"
            "    except OSError as error:\n"
            "        allowed = (errno.EPERM, errno.EACCES, errno.ENOTTY)\n"
            "        assert error.errno in allowed, (name, error.errno)\n"
            "    else:\n"
            "        raise SystemExit('allowed: ' + name)\n"
        )
        check = CheckSpec("denials", (sys.executable, "-B", "-c", code))
        owner, workspace, _ = await self.execute(self.specification(checks=(check,)))
        mode = (workspace.path / "code.txt").stat().st_mode
        report = await ResultValidator(self.store).validate(owner)
        self.assertTrue(report.accepted, report.result.failure)
        self.assertEqual((workspace.path / "code.txt").stat().st_mode, mode)

    @skipUnless(sys.platform == "linux", "Linux policy allowances")
    async def test_linux_policy_permits_threads_and_event_loops(self) -> None:
        code = (
            "import asyncio, threading\n"
            "thread = threading.Thread(target=lambda: None); thread.start(); thread.join()\n"
            "async def main():\n"
            "    await asyncio.to_thread(sum, [1, 2])\n"
            "asyncio.run(main())\n"
        )
        check = CheckSpec("threads", (sys.executable, "-B", "-c", code))
        owner, _, _ = await self.execute(self.specification(checks=(check,)))
        report = await ResultValidator(self.store).validate(owner)
        self.assertTrue(report.accepted, report.result.failure)

    @skipUnless(sys.platform == "linux", "Linux launcher failure")
    async def test_linux_launcher_exec_failure_cannot_satisfy_an_expected_exit(self) -> None:
        script = self.root / "not-a-program"
        script.write_text("not an executable format\n")
        script.chmod(0o700)
        check = CheckSpec("broken", (str(script),), expected_exit_code=1)
        owner, _, _ = await self.execute(self.specification(checks=(check,)))
        report = await ResultValidator(self.store).validate(owner)
        self.assertFalse(report.accepted)
        self.assertEqual(report.result.checks[0].status, CheckStatus.FAILED)
        code = report.result.checks[0].exit_code
        assert code is not None
        self.assertLess(code, 0)
