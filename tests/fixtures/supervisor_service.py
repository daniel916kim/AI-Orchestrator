"""Trusted process fixture: fake capability evidence never enters the production CLI."""

import asyncio
import sys
from dataclasses import replace
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.config import AppConfig, ClientSettings
from ai_orchestrator.domain.models import Capabilities, SandboxMode, Support
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.orchestration.backend import BackendOptions, PtyExecutionBackend
from ai_orchestrator.orchestration.ipc import AlreadyRunning, Ownership
from ai_orchestrator.orchestration.submission import FINAL_MESSAGE
from ai_orchestrator.orchestration.supervisor import Supervisor
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

from .backend_adapter import BackendFakeAdapter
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
    try:
        with Ownership(state) as ownership, Database(state) as db:
            store = Store(db)
            backend = PtyExecutionBackend(
                store,
                options=BackendOptions(grace_seconds=0.1),
                adapter_factory=lambda request: ServiceAdapter(
                    "complete"
                    if scenario == "complete-unknown"
                    else "input-wait"
                    if scenario == "input-unsupported"
                    else scenario
                ),
            )
            service = Supervisor(config, store, backend=backend)
            with patch("ai_orchestrator.orchestration.submission.validate_profile"):
                asyncio.run(service.serve(ownership))
    except AlreadyRunning:
        pass


if __name__ == "__main__":
    main()
