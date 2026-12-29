"""Trusted process fixture: fake capability evidence never enters the production CLI."""

import asyncio
import json
import os
import shutil
import subprocess
import sys
import time
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

from ai_orchestrator.adapters.base import Invocation
from ai_orchestrator.adapters.registry import REGISTRY
from ai_orchestrator.config import AppConfig, ClientSettings, load_config
from ai_orchestrator.domain.models import (
    Capabilities,
    CheckResult,
    CheckStatus,
    ContainerSettings,
    SandboxMode,
    SessionRole,
    Support,
)
from ai_orchestrator.execution import ExecutionRequest
from ai_orchestrator.orchestration.backend import BackendOptions, PtyExecutionBackend
from ai_orchestrator.orchestration.checks import CheckExecution
from ai_orchestrator.orchestration.clarification import Clarifications
from ai_orchestrator.orchestration.coordinator import Coordinator
from ai_orchestrator.orchestration.integration import Integration
from ai_orchestrator.orchestration.ipc import AlreadyRunning, Ownership
from ai_orchestrator.orchestration.submission import FINAL_MESSAGE, CheckSpec
from ai_orchestrator.orchestration.supervisor import Supervisor
from ai_orchestrator.orchestration.workspaces import write_private_json
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.repositories import Store

from .backend_adapter import BackendFakeAdapter, ManualFixtureAdapter
from .fake_adapter import VERSION
from .planning_acceptance import PlanningContainerAdapter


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


class PlanningAdapter(BackendFakeAdapter):
    def __init__(self, wait: bool = False) -> None:
        super().__init__("complete")
        self.wait = wait

    def prepare(self, request: ExecutionRequest) -> Invocation:
        self.request = request
        if request.task.role is SessionRole.PLANNER:
            content = {
                "schema_version": 1,
                "tasks": [
                    {"key": "planner", "brief": "Write result", "artifact_paths": ["result.txt"]}
                ],
            }
        else:
            # The context is durable trusted fixture input, never a fabricated outcome.
            with Database(request.workspace.path.parents[4], read_only=True) as db:
                context = json.loads(
                    db.connection.execute(
                        "SELECT context FROM run_syntheses WHERE run_id=?",
                        (str(request.task.run_id),),
                    ).fetchone()[0]
                )
            content = {
                "schema_version": 1,
                "summary": "Fixture narrative",
                "checkpoint": context["checkpoint"],
                "artifact_references": [],
                "task_references": [],
                "check_references": [],
                "limitations": ["Fixture narrative"],
                "unresolved_work": [],
            }
        program = f"""
import json
from pathlib import Path
def emit(event):
    print(json.dumps({{'event':event,'id':'1'}}),flush=True)
emit('ready'); emit('submitted')
if {self.wait!r}:
    emit('input_request'); input(); emit('resumed')
Path({request.task.criteria.artifact_paths[0]!r}).write_text({json.dumps(content)!r})
emit('completed')
"""
        return Invocation(
            request.profile.executable,
            ("-u", "-c", program),
            request.workspace.path,
            request.session.size,
        )


GUEST_PYTHON = "/usr/local/bin/python3"
# Scripted stand-in for a client inside a real owned container.
GUEST_PROGRAM = """
import json, sys, time
from pathlib import Path
def emit(event):
    print(json.dumps({{'event': event}}), flush=True)
emit('ready')
emit('submitted')
if {complete!r}:
    for _ in range(40):
        emit('answer')
    Path('/workspace/result.txt').write_text('done\\n')
    Path('/workspace/{final}').write_text('Fixture completed.\\n')
    emit('completed')
else:
    emit('hanging')
    time.sleep(60)
"""


class ContainerAdapter(BackendFakeAdapter):
    def prepare(self, request: ExecutionRequest) -> Invocation:
        self.request = request
        program = GUEST_PROGRAM.format(complete=self.scenario == "complete", final=FINAL_MESSAGE)
        return Invocation(
            Path(GUEST_PYTHON),
            ("-I", "-B", "-u", "-c", program),
            request.workspace.path,
            request.session.size,
        )


def container_client(client: ClientSettings) -> ClientSettings:
    """Register the fixture against the opt-in local engine and image."""
    engine = shutil.which("docker")
    assert engine is not None
    settings = ContainerSettings(
        os.environ["AI_ORCHESTRATOR_CONTAINER_IMAGE"],
        Path(os.environ["AI_ORCHESTRATOR_CONTAINER_SOCKET"]),
        GUEST_PYTHON,
    )
    version = subprocess.run(
        [
            engine,
            "--host",
            f"unix://{settings.socket}",
            "run",
            "--rm",
            "--network",
            "none",
            "--entrypoint",
            GUEST_PYTHON,
            settings.image,
            "--version",
        ],
        capture_output=True,
        check=True,
        timeout=30,
    ).stdout.decode()
    return replace(
        client, executable=engine, tested_versions=(version.strip(),), container=settings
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


def barrier(state: Path, name: str) -> None:
    """Hold this process at a named lifecycle boundary until the test kills it."""
    write_private_json(state / f"{name}-ready.json", {"waiting": True})
    time.sleep(30)
    raise RuntimeError(f"{name} fixture barrier expired")


class WaitingChecks:
    def __init__(self, state: Path) -> None:
        self.state = state

    def run(
        self,
        check: CheckSpec,
        workspace: Path,
        directory: Path,
        cancel: object,
        remaining_seconds: float,
    ) -> CheckExecution:
        barrier(self.state, "combined")
        return CheckExecution(CheckResult(check.name, CheckStatus.UNKNOWN), True)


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
    if len(sys.argv) > 3:
        config = load_config(Path(sys.argv[3]))  # Rehearse a prepared acceptance case.
    elif scenario.startswith("container-"):
        config = replace(config, clients=(container_client(config.clients[0]),))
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
                    PlanningContainerAdapter(state.parent.name)
                    if scenario == "container-planning"
                    else PlanningAdapter(wait=scenario == "planning-wait")
                    if scenario.startswith("planning")
                    and request.task.role is not SessionRole.WORKER
                    else ServiceAdapter("complete")
                    if scenario.startswith("planning")
                    else ManualFixtureAdapter(confirmation=True)
                    if scenario in {"manual", "mixed-manual"} and request.profile.name == "fixture"
                    else ContainerAdapter(scenario.removeprefix("container-"))
                    if scenario.startswith("container-")
                    else ServiceAdapter(
                        "complete"
                        if scenario
                        in {
                            "complete-unknown",
                            "integration-wait",
                            "combined-wait",
                            "combined-native",
                        }
                        else "input-wait"
                        if scenario in {"input-unsupported", "coordinator-wait", "mixed-manual"}
                        else scenario
                    )
                ),
            )
            service = Supervisor(config, store, backend=backend)
            if scenario == "combined-wait":
                service.validator.runner = WaitingChecks(state)
            with (
                patch(
                    "ai_orchestrator.adapters.registry.REGISTRY",
                    {**REGISTRY, "codex": replace(REGISTRY["codex"], validate=lambda p, r: None)},
                )
                if scenario == "container-planning"
                else patch.dict({}, {}),
                patch("ai_orchestrator.adapters.codex_profile.TESTED_VERSION", VERSION)
                if scenario.startswith("planning")
                else patch.dict({}, {}),
                patch("ai_orchestrator.adapters.selection.verify_version")
                if scenario.startswith("planning")
                else patch.dict({}, {}),
                patch(
                    "ai_orchestrator.adapters.codex_profile.OBSERVED_CAPABILITIES",
                    config.clients[0].capabilities,
                )
                if scenario.startswith("planning")
                else patch.dict({}, {}),
                patch(
                    "ai_orchestrator.orchestration.submission.validate_profile",
                    side_effect=(
                        (lambda *args, **kwargs: barrier(state, "admission"))
                        if scenario == "admission-wait"
                        else None
                    ),
                ),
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
