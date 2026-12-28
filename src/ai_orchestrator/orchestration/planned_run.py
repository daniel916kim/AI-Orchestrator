"""Live planning/review ownership feeding the existing worker pool; never a resume queue."""

import asyncio
from uuid import UUID

from ai_orchestrator.config import AppConfig
from ai_orchestrator.domain.planning import AcceptanceMode
from ai_orchestrator.storage.repositories import StaleRecord, Store

from .backend import PtyExecutionBackend
from .coordinator import Coordinator
from .plan_acceptance import Planning
from .planner import PlannerExecution
from .pool import RunPool
from .run_validation import RunValidator
from .submission import AdmittedSubmission
from .synthesis import SynthesisExecution, prepare_synthesis
from .validation import ResultValidator


class PlannedRun:
    def __init__(
        self,
        config: AppConfig,
        store: Store,
        backend: PtyExecutionBackend,
        validator: ResultValidator,
        coordinator: Coordinator,
    ) -> None:
        self.config, self.store = config, store
        self.backend, self.validator = backend, validator
        self.coordinator = coordinator
        self.planning = Planning(coordinator, config)
        self.planner = PlannerExecution(config, store, backend, coordinator)
        self.synthesis = SynthesisExecution(config, store, backend, coordinator)
        self.pool: RunPool | None = None
        self.proposal_id: UUID | None = None
        self.review_ready = asyncio.Event()
        self.decision = asyncio.Event()
        self.started = False
        self.cancelled = False

    def accept(
        self,
        proposal_id: UUID,
        revision: int,
        digest: str,
        *,
        operator: str,
        automatic: bool = False,
    ) -> AdmittedSubmission:
        if not self.review_ready.is_set() or proposal_id != self.proposal_id:
            raise StaleRecord("live proposal is not ready for review")
        admitted = self.planning.accept(
            proposal_id, revision, digest, operator=operator, automatic=automatic
        )
        if self.pool is None:
            self.pool = RunPool(
                self.config,
                self.store,
                self.backend,
                self.validator,
                self.coordinator,
                self.planning.accepted_graph(),
            )
        self.decision.set()
        return admitted

    def reject(self, proposal_id: UUID, revision: int, digest: str, *, operator: str) -> None:
        if not self.review_ready.is_set() or proposal_id != self.proposal_id:
            raise StaleRecord("live proposal is not ready for review")
        self.planning.reject(proposal_id, revision, digest, operator=operator)
        self.decision.set()

    def request_cancel(self) -> None:
        self.cancelled = True
        if self.synthesis.started:
            self.synthesis.request_cancel()
        if self.pool is not None:
            self.pool.request_cancel()
        else:
            self.planner.request_cancel()
        self.decision.set()

    async def run(self) -> None:
        if self.started:
            raise ValueError("planned execution cannot be replayed")
        self.started = True
        if self.cancelled:
            return
        try:
            self.proposal_id = await self.planner.run()
            if self.proposal_id is None or self.cancelled:
                return
            self.review_ready.set()
            if self.planning.authority().specification.acceptance_mode is AcceptanceMode.VALIDATED:
                row = self.planning.records.proposal(self.coordinator.run_id, self.proposal_id)
                self.accept(
                    self.proposal_id,
                    row["revision"],
                    row["artifact_digest"],
                    operator="supervisor",
                    automatic=True,
                )
            # Review consumes the admitted run slot, but owns no client or capacity reservation.
            await self.decision.wait()
            if self.cancelled:
                if self.pool is not None and self.pool.cancellation is not None:
                    await self.pool.cancellation
                return
            if self.pool is None:
                return
            await self.pool.run()
            if self.planning.authority().specification.synthesis is not None:
                if not self.cancelled and not self.pool.failed:
                    preparation = asyncio.create_task(
                        asyncio.to_thread(prepare_synthesis, self.config, self.coordinator)
                    )
                    try:
                        ready = await asyncio.shield(preparation)
                    except asyncio.CancelledError:
                        self.request_cancel()
                        await asyncio.gather(preparation, return_exceptions=True)
                        raise
                    if ready and not self.cancelled:
                        await self.synthesis.run()

        except asyncio.CancelledError:
            self.request_cancel()
            if self.pool is not None:
                await self.pool.close()
            raise
        finally:
            if (
                self.pool is not None
                and self.pool.finalization_job is not None
                and self.pool.finalization_job.done()
                and self.planning.authority().specification.synthesis is not None
            ):
                RunValidator(self.coordinator, self.pool.integration_cancel).publish()
            if self.synthesis.cancellation is not None:
                await self.synthesis.cancellation
            if self.planner.cancellation is not None:
                await self.planner.cancellation
