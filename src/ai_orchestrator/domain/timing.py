"""Monotonic active-time accounting; only confirmed input waits pause time."""

from dataclasses import dataclass, replace
from uuid import UUID

from . import validation as v
from .models import AttemptRef, InputRequest, InputStatus


@dataclass(frozen=True, slots=True)
class ActiveClock:
    owner: AttemptRef
    last_observed: float
    elapsed: float = 0
    active_since: float | None = None
    waiting_request_id: UUID | None = None
    stopped: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.owner, AttemptRef):
            raise ValueError("clock owner must be AttemptRef")
        v.number(self.last_observed, "last_observed")
        v.number(self.elapsed, "elapsed")
        v.boolean(self.stopped, "stopped")
        if self.waiting_request_id is not None:
            v.identifier(self.waiting_request_id, "waiting request id")
        if self.active_since is not None:
            v.number(self.active_since, "active_since")
            if self.active_since > self.last_observed or self.waiting_request_id or self.stopped:
                raise ValueError("clock cannot be active while waiting or stopped")
        if self.stopped and self.waiting_request_id is not None:
            raise ValueError("a stopped clock cannot wait for input")

    @classmethod
    def start(cls, owner: AttemptRef, now: float) -> "ActiveClock":
        return cls(owner, now, active_since=now)

    def seconds(self, now: float) -> float:
        v.number(now, "monotonic time")
        if now < self.last_observed:
            raise ValueError("monotonic time cannot move backwards")
        return self.elapsed + (0 if self.active_since is None else now - self.active_since)

    def pause_for_input(self, request: InputRequest, now: float) -> "ActiveClock":
        elapsed = self.seconds(now)
        if (
            self.active_since is None
            or not request.confirmed
            or request.owner != self.owner
            or request.status is not InputStatus.PENDING
        ):
            raise ValueError("only an active clock and confirmed pending input can pause time")
        return replace(
            self,
            last_observed=now,
            elapsed=elapsed,
            active_since=None,
            waiting_request_id=request.id,
        )

    def resume(self, request: InputRequest, now: float) -> "ActiveClock":
        self.seconds(now)
        if (
            self.stopped
            or request.id != self.waiting_request_id
            or request.owner != self.owner
            or request.status is not InputStatus.RESPONDED
        ):
            raise ValueError("clock requires a matching resolved response to resume")
        return replace(self, last_observed=now, active_since=now, waiting_request_id=None)

    def stop(self, now: float) -> "ActiveClock":
        if self.stopped:
            raise ValueError("clock is already stopped")
        return replace(
            self,
            last_observed=now,
            elapsed=self.seconds(now),
            active_since=None,
            waiting_request_id=None,
            stopped=True,
        )
