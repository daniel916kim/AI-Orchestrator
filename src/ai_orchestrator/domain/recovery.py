"""Durable recovery evidence, independent of live execution capabilities."""

from dataclasses import dataclass
from enum import StrEnum

from .states import SubmissionState


class CleanupState(StrEnum):
    CONFIRMED = "confirmed"
    UNRESOLVED = "unresolved"
    NOT_APPLICABLE = "not_applicable"


class RecoveryOutcome(StrEnum):
    PRESERVED = "preserved"
    INTERRUPTED = "interrupted"
    UNRESOLVED = "unresolved"


@dataclass(frozen=True, slots=True)
class RecoveryRecord:
    id: str
    resource_kind: str
    resource_id: str
    supervisor_id: str
    previous_owner_id: str | None
    run_id: str | None
    task_id: str | None
    attempt_id: str | None
    session_id: str | None
    phase: str
    submission: SubmissionState
    cleanup: CleanupState
    evidence: str
    revision: int
    outcome: RecoveryOutcome | None
    reason: str
    hold: bool
