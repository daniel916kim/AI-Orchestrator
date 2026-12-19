"""Acceptance, ownership, and external-data checks without client execution."""

import json
import unittest
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

from ai_orchestrator.adapters.base import Invocation, validate_adapter_observations
from ai_orchestrator.domain.events import (
    ArtifactRecorded,
    AttemptStateChanged,
    CheckObserved,
    CleanupObserved,
    ClientFailureObserved,
    ClientSessionObserved,
    CommandOutcomeObserved,
    CompletionObserved,
    Diagnostic,
    Event,
    EventScope,
    EventSource,
    ExecutionTimingObserved,
    InputAcknowledged,
    InputRequested,
    InputResolved,
    Observation,
    OutputRecorded,
    Payload,
    ProcessStateChanged,
    RunStateChanged,
    SubmissionObserved,
    TaskStateChanged,
    UsageReported,
    ValidationFinished,
    ValidationStarted,
    validate_event_order,
)
from ai_orchestrator.domain.models import (
    ApprovalPolicy,
    Artifact,
    Attempt,
    AttemptRef,
    AttemptResult,
    Capabilities,
    Capability,
    CheckResult,
    CheckStatus,
    ClientProfile,
    CompletionCriteria,
    Failure,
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
    TerminalSize,
    UnsupportedCapability,
    Usage,
    Workspace,
)
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    InvalidTransition,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
)
from ai_orchestrator.domain.timing import ActiveClock
from ai_orchestrator.execution import ExecutionRequest, UserInput

NOW = datetime(2026, 12, 17, tzinfo=UTC)


class DomainFixture(unittest.TestCase):
    def setUp(self) -> None:
        self.ref = AttemptRef(uuid4(), uuid4(), uuid4())
        self.criteria = CompletionCriteria(("result.txt",), ("unit",))
        self.task = Task(
            self.ref.task_id,
            self.ref.run_id,
            "Write a result",
            self.criteria,
            state=TaskState.READY,
        )
        self.profile = ClientProfile(
            uuid4(),
            "test client",
            Path("/client"),
            ("1.0",),
            Capabilities(completion=Support.SUPPORTED),
            SandboxMode.WORKSPACE_WRITE,
        )
        self.workspace = Workspace(uuid4(), self.ref, Path("/workspace"), "a" * 40, "attempt")
        self.session = Session(uuid4(), self.ref)
        self.attempt = Attempt(self.ref, self.profile.id, self.workspace.id, self.criteria)
        self.artifact = Artifact(uuid4(), self.ref, "result.txt", verified=True)
        self.result = AttemptResult(
            self.ref,
            SubmissionState.SUBMITTED,
            CompletionState.CONFIRMED,
            ProcessState.EXITED,
            exit_code=0,
            artifacts=(self.artifact,),
            checks=(CheckResult("unit", CheckStatus.PASSED),),
        )
        self.request = InputRequest(
            uuid4(), self.ref, InputKind.CLARIFICATION, "Which result?", NOW, confirmed=True
        )
        self.input_owner = uuid4()

    def running(self) -> Attempt:
        return self.attempt.transition(AttemptState.STARTING).transition(AttemptState.RUNNING)


class AcceptanceTests(DomainFixture):
    def test_success_requires_attempt_evidence_before_task_success(self) -> None:
        task = self.task.transition(TaskState.RUNNING)
        running = self.running()
        with self.assertRaises(ValueError):
            task.transition(TaskState.SUCCEEDED)
        with self.assertRaises(ValueError):
            running.transition(AttemptState.SUCCEEDED)
        with self.assertRaises(ValueError):
            task.accept_attempt(running)
        accepted = running.accept_result(self.result)
        self.assertEqual(accepted.state, AttemptState.SUCCEEDED)
        self.assertEqual(task.accept_attempt(accepted).state, TaskState.SUCCEEDED)
        self.assertEqual(running.state, AttemptState.RUNNING)
        self.assertEqual(self.task.state, TaskState.READY)

    def test_exit_completion_and_artifact_are_independent(self) -> None:
        invalid: tuple[dict[str, object], ...] = (
            {"completion": CompletionState.NOT_OBSERVED},
            {"completion": CompletionState.AMBIGUOUS},
            {"submission": SubmissionState.UNKNOWN},
            {"submission": SubmissionState.NOT_SUBMITTED},
            {"artifacts": ()},
            {"artifacts": (replace(self.artifact, verified=False),)},
            {"checks": ()},
            {"checks": (CheckResult("unit", CheckStatus.FAILED, 1),)},
            {"checks": (CheckResult("unit", CheckStatus.UNKNOWN),)},
            {"exit_code": 1},
            {"failure": Failure("denied", "Command denied by sandbox", False)},
            {"process_state": ProcessState.RUNNING, "exit_code": None},
            {"process_state": ProcessState.LOST, "exit_code": None},
        )
        for changes in invalid:
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.running().accept_result(replace(self.result, **changes))  # type: ignore[arg-type]

    def test_persistent_mode_needs_explicit_confirmed_completion(self) -> None:
        persistent = replace(
            self.result,
            process_state=ProcessState.RUNNING,
            exit_code=None,
            requires_process_exit=False,
        )
        self.assertEqual(self.running().accept_result(persistent).state, AttemptState.SUCCEEDED)
        with self.assertRaises(ValueError):
            self.running().accept_result(replace(persistent, completion=CompletionState.AMBIGUOUS))

    def test_late_results_cannot_revive_terminal_attempts(self) -> None:
        running = self.running()
        terminal = (
            running.transition(AttemptState.CANCELLED),
            running.transition(AttemptState.INTERRUPTED),
            running.transition(AttemptState.FAILED),
            running.accept_result(self.result),
        )
        for attempt in terminal:
            with self.subTest(state=attempt.state), self.assertRaises(InvalidTransition):
                attempt.accept_result(self.result)
            for target in (AttemptState.STARTING, AttemptState.RUNNING):
                with (
                    self.subTest(state=attempt.state, target=target),
                    self.assertRaises(InvalidTransition),
                ):
                    attempt.transition(target)
        new = replace(self.attempt, owner=replace(self.ref, attempt_id=uuid4()))
        self.assertEqual(new.state, AttemptState.PENDING)
        self.assertEqual(terminal[2].state, AttemptState.FAILED)

    def test_cross_attempt_artifacts_and_results_are_rejected(self) -> None:
        foreign = replace(self.ref, attempt_id=uuid4())
        with self.assertRaises(ValueError):
            replace(self.result, artifacts=(replace(self.artifact, owner=foreign),))
        with self.assertRaises(ValueError):
            self.running().accept_result(replace(self.result, owner=foreign, artifacts=()))
        with self.assertRaises(ValueError):
            replace(self.result, artifacts=(self.artifact, replace(self.artifact, id=uuid4())))
        with self.assertRaises(ValueError):
            replace(
                self.result,
                checks=(
                    CheckResult("unit", CheckStatus.PASSED),
                    CheckResult("unit", CheckStatus.FAILED),
                ),
            )

    def test_session_exit_does_not_change_attempt_or_task(self) -> None:
        session = self.session.transition(ProcessState.STARTING).transition(
            ProcessState.RUNNING, process=ProcessIdentity(100, 100, 100, "live-owner-token")
        )
        exited = session.transition(ProcessState.EXITED, exit_code=0)
        self.assertEqual(exited.state, ProcessState.EXITED)
        self.assertEqual(self.attempt.state, AttemptState.PENDING)
        self.assertEqual(self.task.state, TaskState.READY)
        with self.assertRaises(InvalidTransition):
            exited.transition(ProcessState.RUNNING)
        with self.assertRaises(ValueError):
            self.session.transition(ProcessState.STARTING, exit_code=0)
        lost = session.transition(ProcessState.LOST)
        with self.assertRaises(InvalidTransition):
            lost.transition(ProcessState.EXITED, exit_code=0)


class InputAndTimingTests(DomainFixture):
    def resolved(self) -> InputRequest:
        return self.request.claim(self.input_owner).resolve(
            self.request.id, self.input_owner, InputStatus.RESPONDED, NOW + timedelta(seconds=10)
        )

    def test_single_input_owner_and_resolution_metadata(self) -> None:
        claimed = self.request.claim(self.input_owner)
        with self.assertRaises(ValueError):
            claimed.claim(uuid4())
        for request_id, owner_id in ((uuid4(), self.input_owner), (self.request.id, uuid4())):
            with self.subTest(request_id=request_id, owner=owner_id), self.assertRaises(ValueError):
                claimed.resolve(request_id, owner_id, InputStatus.RESPONDED, NOW)
        resolved = self.resolved()
        with self.assertRaises(ValueError):
            resolved.resolve(resolved.id, self.input_owner, InputStatus.RESPONDED, NOW)
        self.assertNotIn("content", asdict(resolved))
        self.assertNotIn("response", asdict(resolved))

    def test_stale_and_unresolved_requests_cannot_resume_attempt(self) -> None:
        waiting = self.running().wait_for_input(self.request)
        with self.assertRaises(ValueError):
            waiting.transition(AttemptState.RUNNING)
        for request in (
            self.request,
            replace(self.resolved(), id=uuid4()),
            replace(self.resolved(), status=InputStatus.DECLINED),
        ):
            with self.subTest(status=request.status), self.assertRaises(ValueError):
                waiting.resume(request)
        self.assertEqual(waiting.resume(self.resolved()).state, AttemptState.RUNNING)

    def test_startup_input_wait_resumes_startup_without_claiming_submission(self) -> None:
        starting = self.attempt.transition(AttemptState.STARTING)
        waiting = starting.wait_for_input(self.request)
        resumed = waiting.resume(self.resolved())
        self.assertEqual(resumed.state, AttemptState.STARTING)
        self.assertEqual(resumed.submission, SubmissionState.NOT_SUBMITTED)
        self.assertEqual(resumed.transition(AttemptState.RUNNING).state, AttemptState.RUNNING)
        with self.assertRaises(ValueError):
            waiting.transition(AttemptState.STARTING)

    def test_input_is_ephemeral_and_requires_supported_owned_path(self) -> None:
        claimed = self.request.claim(self.input_owner)
        response = UserInput(claimed.id, self.ref, self.input_owner, "private answer")
        self.assertNotIn("private answer", repr(response))
        with self.assertRaises(UnsupportedCapability):
            response.validate_for(claimed, self.profile)
        profile = replace(
            self.profile,
            capabilities=replace(self.profile.capabilities, live_input=Support.SUPPORTED),
        )
        response.validate_for(claimed, profile)
        for request in (
            self.resolved(),
            replace(claimed, id=uuid4()),
            replace(claimed, input_owner_id=uuid4()),
        ):
            with self.subTest(request=request.id), self.assertRaises(ValueError):
                response.validate_for(request, profile)

    def test_confirmed_wait_excludes_only_its_elapsed_time(self) -> None:
        clock = ActiveClock.start(self.ref, 10)
        paused = clock.pause_for_input(self.request, 15)
        self.assertEqual(paused.seconds(100), 5)
        resumed = paused.resume(self.resolved(), 100)
        self.assertEqual(resumed.seconds(103), 8)
        stopped = resumed.stop(104)
        self.assertEqual(stopped.seconds(1000), 9)
        with self.assertRaises(ValueError):
            stopped.resume(self.resolved(), 1001)

    def test_unknown_prompt_or_stall_cannot_pause_active_time(self) -> None:
        clock = ActiveClock.start(self.ref, 10)
        unknown = replace(self.request, kind=InputKind.UNKNOWN, confirmed=False)
        for request in (
            unknown,
            replace(self.request, confirmed=False),
            replace(self.request, owner=replace(self.ref, attempt_id=uuid4())),
        ):
            with self.subTest(request=request.kind), self.assertRaises(ValueError):
                clock.pause_for_input(request, 12)
        self.assertEqual(clock.seconds(15), 5)
        with self.assertRaises(ValueError):
            clock.pause_for_input(self.request, 9)
        paused = clock.pause_for_input(self.request, 15)
        with self.assertRaises(ValueError):
            paused.resume(replace(self.resolved(), id=uuid4()), 20)
        with self.assertRaises(ValueError):
            paused.resume(self.request, 20)


class BoundaryTests(DomainFixture):
    def test_adapter_observation_boundary_preserves_ownership_and_event_authority(self) -> None:
        request = ExecutionRequest(
            self.task, self.attempt, self.workspace, self.session, self.profile, "1.0"
        )
        observation = Observation(
            EventScope.for_attempt(self.ref, self.session.id),
            Diagnostic("info", "client output"),
            NOW,
            EventSource.CLIENT,
        )
        validate_adapter_observations(request, (observation,))
        for invalid in (
            replace(observation, source=EventSource.ENGINE),
            replace(observation, scope=EventScope.for_attempt(self.ref, uuid4())),
            observation.record(1),
        ):
            with self.subTest(observation=invalid), self.assertRaises(ValueError):
                validate_adapter_observations(request, (invalid,))

    def test_profiles_reject_unverified_versions_and_required_capabilities(self) -> None:
        self.profile.require_version("1.0")
        with self.assertRaises(ValueError):
            self.profile.require_version("1.1")
        for support in (Support.UNKNOWN, Support.UNSUPPORTED):
            with self.subTest(support=support), self.assertRaises(UnsupportedCapability):
                Capabilities(live_input=support).require(Capability.LIVE_INPUT)
        self.assertIsNone(Usage().input_tokens)
        self.assertIsNone(Usage().output_tokens)
        self.assertEqual(self.profile.approval_policy, ApprovalPolicy.ON_REQUEST)

    def test_execution_request_checks_relationships_freshness_and_capabilities(self) -> None:
        request = ExecutionRequest(
            self.task, self.attempt, self.workspace, self.session, self.profile, "1.0"
        )
        changes: tuple[dict[str, object], ...] = (
            {"client_version": "unverified"},
            {"task": replace(self.task, state=TaskState.PENDING)},
            {"task": replace(self.task, criteria=CompletionCriteria(("other.txt",)))},
            {"workspace": replace(self.workspace, id=uuid4())},
            {"session": replace(self.session, owner=replace(self.ref, attempt_id=uuid4()))},
            {"attempt": replace(self.attempt, submission=SubmissionState.UNKNOWN)},
            {"attempt": self.running()},
            {"required_capabilities": (Capability.FORCED_CLEANUP,)},
            {"continuation_id": "previous-session"},
        )
        for patch in changes:
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                replace(request, **patch)  # type: ignore[arg-type]
        resumable = replace(
            self.profile, capabilities=replace(self.profile.capabilities, resume=Support.SUPPORTED)
        )
        self.assertEqual(
            replace(request, profile=resumable, continuation_id="previous-session").continuation_id,
            "previous-session",
        )

    def test_paths_arguments_and_invalid_external_values(self) -> None:
        for path in ("../result", "/result", "a/../result", "a//result", "./result", ".", "a\\b"):
            with self.subTest(path=path), self.assertRaises(ValueError):
                replace(self.artifact, path=path)
        for model, changes in (
            (self.artifact, {"verified": "yes"}),
            (self.profile, {"id": "not-a-uuid"}),
            (self.profile, {"tested_versions": []}),
            (self.profile, {"sandbox": "workspace-write"}),
            (self.profile, {"arguments": ("arg\x00bad",)}),
            (self.task, {"dependencies": (self.task.id,)}),
            (self.request, {"created_at": datetime(2026, 12, 17)}),
            (self.request, {"kind": InputKind.UNKNOWN, "confirmed": True}),
            (self.session, {"state": ProcessState.RUNNING}),
            (Usage(), {"input_tokens": True}),
            (Usage(), {"output_tokens": -1}),
            (TerminalSize(), {"rows": 65536}),
        ):
            with (
                self.subTest(model=type(model).__name__, changes=changes),
                self.assertRaises(ValueError),
            ):
                replace(model, **changes)
        run = Run(self.ref.run_id, "a goal", RunLimits(2, 1800, 1024), NOW)
        with self.assertRaises(ValueError):
            replace(run.limits, active_seconds_per_task=float("nan"))
        with self.assertRaises(ValueError):
            replace(run.limits, max_sessions=True)
        Invocation(Path("/client"), ("exec", "one argument ; $(literal)", ""), Path("/workspace"))
        with self.assertRaises(ValueError):
            Invocation(Path("client"), (), Path("/workspace"))


class EventTests(DomainFixture):
    def test_all_payloads_round_trip_through_json(self) -> None:
        payloads: tuple[Payload, ...] = (
            RunStateChanged(RunState.PENDING, RunState.RUNNING),
            TaskStateChanged(TaskState.PENDING, TaskState.READY),
            AttemptStateChanged(AttemptState.STARTING, AttemptState.RUNNING),
            ProcessStateChanged(ProcessState.RUNNING, ProcessState.EXITED, 0),
            SubmissionObserved(SubmissionState.UNKNOWN),
            CompletionObserved(CompletionState.AMBIGUOUS),
            InputRequested(self.request.id, InputKind.UNKNOWN, False),
            InputResolved(self.request.id, self.input_owner, InputStatus.DECLINED),
            ArtifactRecorded(self.artifact.id),
            OutputRecorded("transcripts/raw.bin", 0, 100, truncated=True),
            Diagnostic("unknown", '{"type":"turn.completed"} Approval required?'),
            UsageReported(Usage(input_tokens=0, output_tokens=12)),
            ClientSessionObserved("opaque-client-session"),
            CommandOutcomeObserved("item-1", "completed", 0),
            CommandOutcomeObserved("item-2", "failed", 1),
            ClientFailureObserved(Failure("client_error", "Client task failed")),
            InputAcknowledged(self.request.id),
            ExecutionTimingObserved(1.25, self.request.id),
            CleanupObserved(True, True, False),
            ValidationStarted(self.request.id, "validations/report.json"),
            ValidationFinished(self.request.id, "validations/report.json", True),
            CheckObserved(
                CheckResult("unit", CheckStatus.PASSED, 7, 7), "checks/display.txt", True
            ),
        )
        scope = EventScope.for_attempt(self.ref, self.session.id)
        events = []
        for index, payload in enumerate(payloads, 1):
            with self.subTest(payload=type(payload).__name__):
                source = (
                    EventSource.ENGINE
                    if isinstance(
                        payload,
                        (
                            RunStateChanged,
                            TaskStateChanged,
                            AttemptStateChanged,
                            ProcessStateChanged,
                            InputResolved,
                            ExecutionTimingObserved,
                            CleanupObserved,
                            ValidationStarted,
                            CheckObserved,
                        ),
                    )
                    else EventSource.CLIENT
                )
                observation = Observation(scope, payload, NOW, source)
                event = observation.record(index)
                self.assertEqual(Event.from_dict(json.loads(json.dumps(event.to_dict()))), event)
                events.append(event)
        validate_event_order(events)

    def test_client_evidence_payloads_validate_and_require_session_scope(self) -> None:
        with self.assertRaises(ValueError):
            CommandOutcomeObserved("command", "completed", 1)
        with self.assertRaises(ValueError):
            CommandOutcomeObserved("command", "failed", True)
        with self.assertRaises(ValueError):
            CommandOutcomeObserved("command", "in_progress")
        with self.assertRaises(ValueError):
            Observation(
                EventScope.for_attempt(self.ref),
                ClientSessionObserved("client"),
                NOW,
                EventSource.CLIENT,
            )

    def test_malformed_event_envelopes_are_rejected(self) -> None:
        event = Observation(
            EventScope.for_attempt(self.ref),
            CompletionObserved(CompletionState.CONFIRMED),
            NOW,
            EventSource.CLIENT,
        ).record(1)
        for patch in (
            {"id": True},
            {"id": 0},
            {"version": True},
            {"version": 2},
            {"kind": "unknown"},
            {"source": "unknown"},
            {"observed_at": "2026-12-17"},
            {"scope": {"run_id": "bad"}},
            {"payload": {"state": "invented"}},
            {"payload": {"state": "confirmed", "response": "secret"}},
            {"response": "secret"},
        ):
            with self.subTest(patch=patch), self.assertRaises(ValueError):
                Event.from_dict(event.to_dict() | patch)
        encoded = event.to_dict()
        del encoded["payload"]
        with self.assertRaises(ValueError):
            Event.from_dict(encoded)

    def test_provenance_and_terminal_state_payloads_are_validated(self) -> None:
        with self.assertRaises(ValueError):
            EventScope(self.ref.run_id, attempt_id=self.ref.attempt_id)
        with self.assertRaises(ValueError):
            Observation(
                EventScope(self.ref.run_id),
                CompletionObserved(CompletionState.CONFIRMED),
                NOW,
                EventSource.CLIENT,
            )
        with self.assertRaises(ValueError):
            Observation(
                EventScope.for_attempt(self.ref),
                OutputRecorded("raw.bin", 0, 1),
                NOW,
                EventSource.CLIENT,
            )
        with self.assertRaises(InvalidTransition):
            AttemptStateChanged(AttemptState.CANCELLED, AttemptState.SUCCEEDED)
        with self.assertRaises(ValueError):
            ProcessStateChanged(ProcessState.RUNNING, ProcessState.EXITED)
        for payload in (
            TaskStateChanged(TaskState.PENDING, TaskState.READY),
            InputResolved(self.request.id, self.input_owner, InputStatus.RESPONDED),
        ):
            with self.subTest(payload=payload), self.assertRaises(ValueError):
                Observation(EventScope.for_attempt(self.ref), payload, NOW, EventSource.CLIENT)

    def test_serialized_payload_values_are_validated_without_coercion(self) -> None:
        scope = EventScope.for_attempt(self.ref, self.session.id)
        observation = Observation(scope, Diagnostic("test", "message"), NOW, EventSource.CLIENT)
        envelope = observation.record(1).to_dict()
        for kind, payload in (
            ("usage_reported", {"usage": asdict(Usage()) | {"input_tokens": True}}),
            ("output_recorded", {"path": "raw.bin", "offset": 0, "length": -1, "truncated": False}),
            (
                "input_requested",
                {"request_id": str(self.request.id), "kind": "unknown", "confirmed": True},
            ),
            (
                "input_requested",
                {"request_id": str(self.request.id), "kind": "approval", "confirmed": "true"},
            ),
            (
                "input_resolved",
                {
                    "request_id": str(self.request.id),
                    "owner_id": str(self.input_owner),
                    "status": "responded",
                    "content": "private answer",
                },
            ),
        ):
            with self.subTest(kind=kind, payload=payload), self.assertRaises(ValueError):
                Event.from_dict(envelope | {"kind": kind, "payload": payload})
        with self.assertRaises(ValueError):
            Event.from_dict(
                envelope
                | {
                    "scope": {
                        "run_id": "not-a-uuid",
                        "task_id": None,
                        "attempt_id": None,
                        "session_id": None,
                    }
                }
            )

    def test_event_order_uses_durable_ids_not_timestamps(self) -> None:
        first = Observation(
            EventScope(self.ref.run_id), Diagnostic("info", "first"), NOW, EventSource.ENGINE
        ).record(2)
        later = replace(first, id=10, observed_at=NOW - timedelta(seconds=5))
        validate_event_order((first, later), after_id=1)
        for events, cursor in (((later, first), 0), ((first, first), 0), ((first,), 2)):
            with self.subTest(cursor=cursor), self.assertRaises(ValueError):
                validate_event_order(events, after_id=cursor)


if __name__ == "__main__":
    unittest.main()
