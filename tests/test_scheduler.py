"""Deterministic graph policy without SQLite, terminals, or real clients."""

import unittest
from dataclasses import replace
from typing import TypedDict
from uuid import uuid4

from ai_orchestrator.domain.models import (
    Artifact,
    Attempt,
    AttemptRef,
    AttemptResult,
    CompletionCriteria,
    Task,
)
from ai_orchestrator.domain.states import (
    AttemptState,
    CompletionState,
    ProcessState,
    RunState,
    SubmissionState,
    TaskState,
)
from ai_orchestrator.orchestration.scheduler import (
    Capacity,
    StageOutcome,
    TaskSnapshot,
    aggregate,
    schedule,
)


class PassedStages(TypedDict):
    integration: StageOutcome
    combined_checks: StageOutcome


class SchedulerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.run_id = uuid4()
        self.a = self.task()
        self.b = self.task(self.a)
        self.c = self.task(self.a)
        self.d = self.task(self.b, self.c)
        self.capacity = Capacity(preparation_workers=2)

    def task(self, *dependencies: TaskSnapshot) -> TaskSnapshot:
        return TaskSnapshot(
            Task(
                uuid4(),
                self.run_id,
                "Write result",
                CompletionCriteria(("result.txt",)),
                tuple(d.task.id for d in dependencies),
            )
        )

    def accepted(self, item: TaskSnapshot) -> TaskSnapshot:
        owner = AttemptRef(self.run_id, item.task.id, uuid4())
        result = AttemptResult(
            owner,
            SubmissionState.SUBMITTED,
            CompletionState.CONFIRMED,
            ProcessState.EXITED,
            0,
            artifacts=(Artifact(uuid4(), owner, "result.txt", True),),
        )
        attempt = Attempt(owner, uuid4(), uuid4(), item.task.criteria, AttemptState.RUNNING)
        attempt = attempt.accept_result(result)
        task = replace(item.task, state=TaskState.RUNNING).accept_attempt(attempt)
        return replace(
            item, task=task, accepted_attempt=attempt, cleanup_confirmed=True, dispatched=True
        )

    def test_chain_and_diamond_require_acceptance_and_cleanup(self) -> None:
        graph = (self.a, self.b, self.c, self.d)
        self.assertEqual(schedule(graph, self.capacity).dispatch, (self.a.task.id,))
        # A completed turn, early output, and running validation are not acceptance.
        running = replace(
            self.a, task=replace(self.a.task, state=TaskState.RUNNING), dispatched=True
        )
        self.assertEqual(schedule((running, *graph[1:]), self.capacity).ready, ())
        accepted = self.accepted(self.a)
        for incomplete in (
            replace(accepted, cleanup_confirmed=False),
            replace(accepted, accepted_attempt=None),
            replace(accepted, accepted_attempt=self.accepted(self.b).accepted_attempt),
        ):
            self.assertEqual(schedule((incomplete, *graph[1:]), self.capacity).ready, ())
        self.assertEqual(
            schedule((accepted, *graph[1:]), self.capacity).dispatch,
            (self.b.task.id, self.c.task.id),
        )
        self.assertEqual(
            schedule((accepted, self.accepted(self.b), self.c, self.d), self.capacity).ready,
            (self.c.task.id,),
        )
        self.assertEqual(
            schedule(
                (accepted, self.accepted(self.b), self.accepted(self.c), self.d), self.capacity
            ).dispatch,
            (self.d.task.id,),
        )

    def test_stable_ties_capacity_and_repeated_notifications(self) -> None:
        roots = tuple(self.task() for _ in range(6))
        for limit in (1, 2, 4):
            capacity = Capacity(sessions=limit, preparation_workers=limit)
            expected = tuple(t.task.id for t in roots[:limit])
            for _ in range(3):
                self.assertEqual(schedule(roots, capacity).dispatch, expected)
            selected = tuple(
                replace(t, dispatched=True, task=replace(t.task, state=TaskState.RUNNING))
                if i < limit
                else t
                for i, t in enumerate(roots)
            )
            self.assertEqual(
                schedule(selected, replace(capacity, occupied_sessions=limit)).dispatch, ()
            )
        # Reservations, input waits, cancellation and cleanup each retain their slots.
        for occupied in (1, 2, 3):
            plan = schedule(roots, replace(self.capacity, occupied_sessions=occupied))
            self.assertLessEqual(len(plan.dispatch), max(0, 2 - occupied))
        self.assertEqual(
            schedule(roots, replace(self.capacity, occupied_preparations=2)).dispatch, ()
        )
        self.assertEqual(schedule(roots, replace(self.capacity, cleanup_hold=True)).dispatch, ())
        self.assertEqual(schedule(roots, self.capacity, cancelled=True).dispatch, ())

    def test_failed_descendants_and_independent_progress(self) -> None:
        independent = self.task()
        for failure in (
            TaskState.FAILED,
            TaskState.CANCELLED,
            TaskState.INTERRUPTED,
            TaskState.BLOCKED,
        ):
            failed = replace(self.a, task=replace(self.a.task, state=failure))
            plan = schedule((failed, self.b, self.c, self.d, independent), self.capacity)
            self.assertEqual(
                tuple(b.task_id for b in plan.blocked),
                (self.b.task.id, self.c.task.id, self.d.task.id),
            )
            self.assertIn(str(self.a.task.id), plan.blocked[0].reason)
            self.assertEqual(plan.dispatch, (independent.task.id,))

    def test_handoffs_and_predispatch_clarification(self) -> None:
        for gated, reason in (
            (replace(self.a, handoffs_ready=False), "handoffs_unavailable"),
            (replace(self.a, clarification_resolved=False), "clarification_pending"),
        ):
            plan = schedule((gated, self.b), self.capacity)
            self.assertEqual(plan.dispatch, ())
            self.assertEqual(plan.waiting[0].reason, reason)

    def test_aggregate_requires_all_stages_and_cleanup(self) -> None:
        tasks = (self.accepted(self.a), self.accepted(self.b))
        passed = PassedStages(
            integration=StageOutcome.SUCCEEDED, combined_checks=StageOutcome.SUCCEEDED
        )
        self.assertEqual(aggregate(tasks, self.capacity).phase, "integration")
        self.assertEqual(
            aggregate(tasks, self.capacity, integration=StageOutcome.SUCCEEDED).phase,
            "combined_checks",
        )
        self.assertEqual(aggregate(tasks, self.capacity, **passed).state, RunState.SUCCEEDED)
        for capacity in (
            replace(self.capacity, cleanup_hold=True),
            replace(self.capacity, occupied_sessions=1),
            replace(self.capacity, occupied_validations=1),
            replace(self.capacity, occupied_git=1),
        ):
            self.assertEqual(aggregate(tasks, capacity, **passed).state, RunState.RUNNING)
        for key in ("integration", "combined_checks"):
            for stage, expected in (
                (StageOutcome.FAILED, RunState.FAILED),
                (StageOutcome.CANCELLED, RunState.CANCELLED),
                (StageOutcome.INTERRUPTED, RunState.INTERRUPTED),
            ):
                self.assertEqual(
                    aggregate(
                        tasks,
                        self.capacity,
                        integration=stage if key == "integration" else StageOutcome.SUCCEEDED,
                        combined_checks=stage
                        if key == "combined_checks"
                        else StageOutcome.SUCCEEDED,
                    ).state,
                    expected,
                )
        self.assertEqual(
            aggregate(tasks, self.capacity, cancelled=True, **passed).state, RunState.CANCELLED
        )
        self.assertEqual(
            aggregate(tasks, self.capacity, ownership_lost=True, **passed).state,
            RunState.INTERRUPTED,
        )
        incomplete = replace(tasks[0], accepted_attempt=None)
        self.assertEqual(
            aggregate((incomplete,), self.capacity, **passed).phase, "pending_evidence"
        )

    def test_empty_ready_queue_is_not_terminal(self) -> None:
        waiting = replace(self.a, task=replace(self.a.task, state=TaskState.WAITING_FOR_INPUT))
        self.assertEqual(aggregate((waiting, self.b), self.capacity).phase, "pending_input")
        self.assertEqual(
            aggregate((replace(self.a, clarification_resolved=False),), self.capacity).phase,
            "pending_input",
        )
        running = replace(self.a, task=replace(self.a.task, state=TaskState.RUNNING))
        self.assertEqual(
            aggregate((running, self.b), replace(self.capacity, occupied_validations=1)).phase,
            "validating",
        )
        failed = replace(self.a, task=replace(self.a.task, state=TaskState.FAILED))
        blocked = replace(self.b, task=replace(self.b.task, state=TaskState.BLOCKED))
        self.assertEqual(aggregate((failed, blocked), self.capacity).state, RunState.FAILED)
        self.assertEqual(aggregate((failed, self.b), self.capacity).state, RunState.RUNNING)
        self.assertEqual(aggregate((running,), self.capacity, cancelled=True).phase, "cancelling")
        held = aggregate((running,), replace(self.capacity, cleanup_hold=True), cancelled=True)
        self.assertEqual(held.phase, "ownership_unresolved")
        self.assertIn("run_cancelled", held.reasons)

    def test_reject_inconsistent_graphs_and_limits(self) -> None:
        for tasks in (
            (),
            (self.a, self.a),
            (self.b, self.a),
            (self.a, replace(self.b, task=replace(self.b.task, run_id=uuid4()))),
        ):
            with self.assertRaises(ValueError):
                schedule(tasks, self.capacity)
        for kwargs in (
            {"sessions": 0},
            {"sessions": True},
            {"occupied_sessions": -1},
            {"validation_workers": 0},
        ):
            with self.assertRaises(ValueError):
                Capacity(**kwargs)
