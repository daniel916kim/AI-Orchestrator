"""Trusted process fixture: fake capability evidence never enters the production CLI."""

import asyncio
import sys
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.config import AppConfig, ClientSettings
from ai_orchestrator.domain.models import Capabilities, SandboxMode, Support
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.orchestration.backend import BackendOptions, PtyExecutionBackend
from ai_orchestrator.orchestration.clarification import Clarifications
from ai_orchestrator.orchestration.coordinator import Coordinator
from ai_orchestrator.orchestration.integration import Integration
from ai_orchestrator.orchestration.ipc import AlreadyRunning, Ownership
from ai_orchestrator.orchestration.submission import FINAL_MESSAGE
from ai_orchestrator.orchestration.supervisor import Supervisor
from ai_orchestrator.orchestration.workspaces import write_private_json
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

from .backend_adapter import BackendFakeAdapter, ManualFixtureAdapter
from .fake_adapter import VERSION


class ServiceAdapter(BackendFakeAdapter):
    def prepare(self, request: ExecutionRequest) -> Invocation:
        request = replace(request, task=replace(request.task, brief="fixture task"))
        invocation = super().prepare(request)
        return replace(
            invocation,
            arguments=(
                *invocation.arguments,
                "--final-message",
                str(request.workspace.path / FINAL_MESSAGE),
            ),
        )


class ClarifyingCoordinator(Coordinator):
    def initialize(
        self,
        *,
        at: datetime,
        preparation_limit: int = 2,
        validation_limit: int = 1,
        git_limit: int = 1,
    ) -> None:
        super().initialize(
            at=at,
            preparation_limit=preparation_limit,
            validation_limit=validation_limit,
            git_limit=git_limit,
        )
        for task in self._tasks():
            Clarifications(self).request(
                task.task.id, "Which context? Never supply credentials.", at=datetime.now(UTC)
            )


class WaitingIntegration(Integration):
    def _git(self, root: Path, *args: str, limit: int = 1048576) -> bytes:
        result = super()._git(root, *args, limit=limit)
        if args[0] == "apply":
            write_private_json(self.db.paths.root / "integration-ready.json", {"waiting": True})
            if not self.cancel.wait(10):
                raise RuntimeError("integration fixture cancellation barrier expired")
        return result


def main() -> None:
    state = Path(sys.argv[1]).absolute()
    scenario = sys.argv[2]
    config = AppConfig(
        state,
        state.parent,
        clients=(
            ClientSettings(
                UUID("06bed58d-073e-4ba7-b314-82303bad9c67"),
                "fixture",
                sys.executable,
                (VERSION,),
                Capabilities(
                    completion=Support.SUPPORTED,
                    live_input=(
                        Support.UNSUPPORTED
                        if scenario == "input-unsupported"
                        else Support.SUPPORTED
                    ),
                    forced_cleanup=(
                        Support.UNKNOWN if scenario == "complete-unknown" else Support.SUPPORTED
                    ),
                ),
                SandboxMode.WORKSPACE_WRITE,
            ),
        ),
    )
    if scenario == "mixed-manual":
        first = config.clients[0]
        config = replace(
            config,
            clients=(
                first,
                replace(
                    first,
                    id=UUID("88bed58d-073e-4ba7-b314-82303bad9c67"),
                    name="fixture-claude",
                    adapter_kind="claude",
                ),
            ),
        )
    try:
        with Ownership(state) as ownership, Database(state) as db:
            store = Store(db)
            backend = PtyExecutionBackend(
                store,
                options=BackendOptions(grace_seconds=0.1),
                adapter_factory=lambda request: (
                    ManualFixtureAdapter(confirmation=True)
                    if scenario in {"manual", "mixed-manual"} and request.profile.name == "fixture"
                    else ServiceAdapter(
                        "complete"
                        if scenario in {"complete-unknown", "integration-wait"}
                        else "input-wait"
                        if scenario in {"input-unsupported", "coordinator-wait", "mixed-manual"}
                        else scenario
                    )
                ),
            )
            service = Supervisor(config, store, backend=backend)
            with (
                patch("ai_orchestrator.orchestration.submission.validate_profile"),
                patch(
                    "ai_orchestrator.orchestration.supervisor.Coordinator",
                    ClarifyingCoordinator if scenario == "coordinator-wait" else Coordinator,
                ),
                patch(
                    "ai_orchestrator.orchestration.pool.Integration",
                    WaitingIntegration if scenario == "integration-wait" else Integration,
                ),
            ):
                asyncio.run(service.serve(ownership))
    except AlreadyRunning:
        pass


if __name__ == "__main__":
    main()
