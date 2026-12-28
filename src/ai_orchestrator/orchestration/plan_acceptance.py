"""Owner-fenced goal admission, durable proposal review and same-run materialization."""

import hashlib
import json
import os
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from uuid import UUID, uuid4

from ai_orchestrator.adapters.selection import Selection, select_profile
from ai_orchestrator.config import AppConfig, ConfigurationError
from ai_orchestrator.domain import validation as v
from ai_orchestrator.domain.models import CompletionCriteria, Run, SessionRole, Task
from ai_orchestrator.domain.planning import (
    MAX_DOCUMENT_BYTES,
    AcceptanceMode,
    AuthorityEnvelope,
    GoalSpec,
    RunPhase,
    bounded_json,
)
from ai_orchestrator.domain.specifications import SpecificationError
from ai_orchestrator.domain.states import RunState
from ai_orchestrator.storage.paths import require_private
from ai_orchestrator.storage.planning import PlanningRepository
from ai_orchestrator.storage.recovery import RecoveryRepository, require_live_request
from ai_orchestrator.storage.repositories import StaleRecord, Store

from .coordinator import Coordinator
from .handoffs import MAX_FILE_BYTES, handoff_brief, verified_bytes
from .planning import load_proposal, normalize_authority, parse_goal, proposal_graph
from .submission import (
    AdmittedSubmission,
    LimitOverrides,
    RunSpec,
    TaskSpec,
    execution_brief,
    materialize_graph,
    persist_selections,
    select_graph,
)
from .workspaces import bounded_git, inspect_repository


def admit_goal(
    spec: GoalSpec, config: AppConfig, store: Store, *, request_id: UUID, owner_id: UUID
) -> Run:
    """Reserve the existing run slot once; roles and workers are prepared separately."""
    v.identifier(request_id, "start request id")
    v.identifier(owner_id, "owner id")
    if config.state_dir.resolve() != store.db.paths.root:
        raise ConfigurationError("configuration and store must use the same state directory")
    if store.db.connection.in_transaction:
        raise SpecificationError("goal admission requires an independent transaction")
    digest = hashlib.sha256(bounded_json(spec.to_mapping())).hexdigest()

    def existing() -> Run | None:
        row = store.db.connection.execute(
            "SELECT digest FROM start_requests WHERE id=?", (str(request_id),)
        ).fetchone()
        if row is None:
            return None
        if row["digest"] != digest:
            raise StaleRecord("start request identity has different goal content")
        saved = store.db.connection.execute(
            "SELECT run_id FROM planning_runs WHERE request_id=?", (str(request_id),)
        ).fetchone()
        if saved is None:
            raise StaleRecord("goal admission requires reconciliation")
        return store.runs.get(UUID(saved["run_id"]))

    prior = existing()
    if prior:
        return prior
    authority = normalize_authority(spec, config)
    snapshot = inspect_repository(
        authority.specification.repository, authority.specification.base_revision
    )
    now = datetime.now(UTC)
    run = Run(uuid4(), spec.goal, spec.limits, now)
    with store.db.transaction() as connection:
        prior = existing()
        if prior:
            return prior
        if (
            RecoveryRepository(store.db).has_holds()
            or connection.execute(
                "SELECT 1 FROM runs "
                "WHERE state NOT IN ('succeeded','failed','cancelled','interrupted') "
                "UNION ALL SELECT 1 FROM start_requests WHERE response IS NULL LIMIT 1"
            ).fetchone()
        ):
            raise SpecificationError("supervisor already has an unresolved or admitted run")
        connection.execute(
            "INSERT INTO start_requests(id,digest,response) VALUES (?,?,?)",
            (
                str(request_id),
                digest,
                json.dumps(
                    {
                        "version": 1,
                        "id": str(request_id),
                        "result": {"run_id": str(run.id), "admitted": True, "launched": False},
                    }
                ),
            ),
        )
        store.runs.add(run)
        connection.execute(
            "INSERT INTO planning_runs VALUES (?,?,1,?,?,?,?,?,'planning',0,NULL,NULL)",
            (
                str(run.id),
                str(request_id),
                bounded_json(authority.to_mapping()).decode(),
                authority.fingerprint(),
                str(snapshot.repository),
                snapshot.commit,
                int(snapshot.source_dirty),
            ),
        )
        Coordinator(store, run.id, owner_id).initialize(at=now)
    return run


def _publish(path: Path, raw: bytes) -> None:
    """Publish immutable bytes after a committed intent; never replace existing evidence."""
    require_private(path.parent, directory=True)
    temporary = path.with_name(f".{path.name}.{uuid4()}.tmp")
    try:
        with os.fdopen(
            os.open(temporary, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600), "wb"
        ) as out:
            out.write(raw)
            out.flush()
            os.fsync(out.fileno())
        temporary.chmod(0o400)
        os.link(temporary, path)
        descriptor = os.open(path.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(descriptor)
        finally:
            os.close(descriptor)
    finally:
        temporary.unlink(missing_ok=True)


class Planning:
    def __init__(self, coordinator: Coordinator, config: AppConfig) -> None:
        self.coordinator = coordinator
        self.store = coordinator.store
        self.db = self.store.db
        self.run_id = coordinator.run_id
        self.records = PlanningRepository(self.db)
        self.config = config
        if config.state_dir.resolve() != self.db.paths.root:
            raise ConfigurationError("configuration and store must use the same state directory")

    def _active(self) -> None:
        self.coordinator._active()
        require_live_request(self.db, "planning_runs", str(self.run_id))

    def _settled(self, role_reservation: tuple[UUID, UUID, UUID] | None = None) -> None:
        capacity = self.coordinator._capacity()
        if role_reservation is not None:
            dispatch_id, validation_id, git_id = map(str, role_reservation)
            dispatch = self.db.connection.execute(
                "SELECT d.attempt_id FROM dispatch_reservations d JOIN role_executions r "
                "ON r.task_id=d.task_id WHERE d.id=? AND d.run_id=? "
                "AND r.role IN ('planner','synthesis') "
                "AND d.state IN ('running','cleanup') AND d.cleanup_uncertain=0",
                (dispatch_id, str(self.run_id)),
            ).fetchone()
            work = self.db.connection.execute(
                "SELECT id,kind,dispatch_id FROM coordinator_work WHERE run_id=? AND released=0",
                (str(self.run_id),),
            ).fetchall()
            cleanup = (
                None
                if dispatch is None
                else self.db.connection.execute(
                    "SELECT payload FROM events WHERE attempt_id=? AND kind='cleanup_observed' "
                    "ORDER BY id DESC LIMIT 1",
                    (dispatch["attempt_id"],),
                ).fetchone()
            )
            if (
                dispatch is None
                or cleanup is None
                or json.loads(cleanup[0])
                != {"group_absent": True, "descriptors_closed": True, "tool_cleanup_verified": True}
                or {(row["id"], row["kind"], row["dispatch_id"]) for row in work}
                != {(validation_id, "validation", dispatch_id), (git_id, "git", None)}
                or capacity.cleanup_hold
                or capacity.occupied_sessions != 1
                or capacity.occupied_preparations
                or capacity.occupied_validations != 1
                or capacity.occupied_git != 1
            ):
                raise StaleRecord("role validation requires its exact cleaned reservation")
            return
        if (
            capacity.cleanup_hold
            or capacity.occupied_sessions
            or capacity.occupied_preparations
            or capacity.occupied_validations
            or capacity.occupied_git
        ):
            raise StaleRecord("planning review requires settled execution and confirmed cleanup")

    def role_prepared(self, task_id: UUID) -> None:
        """Complete preparation only once all ordinary ownership records are bound."""
        with self.db.transaction() as connection:
            self._active()
            row = connection.execute(
                "SELECT r.role,a.id FROM role_executions r JOIN attempts a ON a.task_id=r.task_id "
                "JOIN workspaces w ON w.attempt_id=a.id JOIN sessions s ON s.attempt_id=a.id "
                "WHERE r.task_id=? AND r.run_id=?",
                (str(task_id), str(self.run_id)),
            ).fetchone()
            if row is None:
                raise StaleRecord("role preparation lacks attempt/session/workspace ownership")
            expected = RunPhase.PLANNING if row["role"] == "planner" else RunPhase.SYNTHESIS
            if self.records.get(self.run_id)["phase"] != expected.value:
                raise StaleRecord("role preparation phase changed")
            self.records.finish(task_id)
            self.coordinator._event("role_prepared", str(task_id), datetime.now(UTC), task_id)

    def authority(self) -> AuthorityEnvelope:
        row = self.records.get(self.run_id)
        value = json.loads(row["envelope"])
        authority = AuthorityEnvelope(
            parse_goal(value["specification"], base_dir=self.db.paths.root)
        )
        if (
            bounded_json(value) != bounded_json(authority.to_mapping())
            or authority.fingerprint() != row["envelope_digest"]
            or str(authority.specification.repository) != row["repository"]
            or authority.specification.base_revision != row["base_commit"]
        ):
            raise StaleRecord("saved planning authority changed")
        return authority

    def prepare_role(
        self,
        role: SessionRole,
        *,
        provenance: dict[str, object] | None = None,
        brief: str | None = None,
    ) -> Task:
        """Allocate an internal task identity using ordinary attempt/workspace ownership."""
        v.enum(role, SessionRole, "session role")
        authority = self.authority()
        spec = authority.specification
        contract = spec.planner if role is SessionRole.PLANNER else spec.synthesis
        expected = RunPhase.PLANNING if role is SessionRole.PLANNER else RunPhase.SYNTHESIS
        if role is SessionRole.WORKER or contract is None:
            raise SpecificationError("role is not authorized")
        evidence = bounded_json(
            {
                "envelope_digest": authority.fingerprint(),
                "accepted_graph_digest": self.records.get(self.run_id)["accepted_graph_digest"],
                "context": provenance or {},
            }
        ).decode()
        selection = select_profile(
            self.config, contract.profile, (), spec.requirements, verify_native=True
        )
        execution = (
            None
            if brief is None
            else TaskSpec(
                repository=(
                    spec.repository
                    if role is SessionRole.PLANNER
                    else Path(
                        self.db.connection.execute(
                            "SELECT workspace_path FROM integrations WHERE run_id=?",
                            (str(self.run_id),),
                        ).fetchone()[0]
                    )
                ),
                base_revision=(
                    spec.base_revision
                    if role is SessionRole.PLANNER
                    else self.db.connection.execute(
                        "SELECT checkpoint FROM run_syntheses WHERE run_id=?",
                        (str(self.run_id),),
                    ).fetchone()[0]
                ),
                brief=brief,
                artifact_paths=(
                    "proposal.json" if role is SessionRole.PLANNER else "synthesis.json",
                ),
                client_profile=contract.profile,
                requirements=spec.requirements,
                schema_version=3,
                limits=LimitOverrides(active_seconds_per_task=contract.active_seconds),
            )
        )
        task = Task(
            uuid4(),
            self.run_id,
            brief if brief is not None else spec.goal,
            CompletionCriteria(
                ("proposal.json" if role is SessionRole.PLANNER else "synthesis.json",)
            ),
            role=role,
            specification_digest=None if execution is None else execution.fingerprint(),
        )
        with self.db.transaction() as connection:
            self._active()
            if self.records.get(self.run_id)["phase"] != expected.value:
                raise StaleRecord("role is outside its authorized phase")
            saved = connection.execute(
                "SELECT task_id,provenance FROM role_executions WHERE run_id=? AND role=?",
                (str(self.run_id), role.value),
            ).fetchone()
            if saved:
                if saved["provenance"] != evidence or (
                    brief is not None
                    and self.store.tasks.get(UUID(saved["task_id"])).brief != brief
                ):
                    raise StaleRecord("role provenance changed")
                return self.store.tasks.get(UUID(saved["task_id"]))
            try:
                profile = self.store.profiles.get(selection.profile.id)
            except KeyError:
                self.store.profiles.add(selection.profile)
            else:
                if profile != selection.profile:
                    raise ConfigurationError("changed client settings require a new profile ID")
            self.store.tasks.add_many((task,), at=datetime.now(UTC))
            connection.execute(
                "INSERT INTO role_executions VALUES (?,?,1,?,?,?,?)",
                (
                    str(task.id),
                    str(self.run_id),
                    role.value,
                    bounded_json(selection.to_mapping()).decode(),
                    contract.active_seconds,
                    evidence,
                ),
            )
            self.records.intent(
                task.id,
                self.run_id,
                "role_preparation",
                {"task_id": str(task.id), "role": role.value},
            )
            self.coordinator._event(
                "role_preparation_intent", role.value, datetime.now(UTC), task.id
            )
        return task

    def capture_proposal(self, proposal_id: UUID, raw: bytes) -> None:
        """Persist exact bounded bytes, including invalid output, before graph validation."""
        if self.db.connection.in_transaction:
            raise SpecificationError("proposal capture requires independent transactions")
        v.identifier(proposal_id, "proposal id")
        caps = self.authority().specification.planning_limits
        if not raw or len(raw) > caps.proposal_bytes:
            raise SpecificationError("proposal artifact exceeds authorized byte limit")
        digest = hashlib.sha256(raw).hexdigest()
        reference = f"runs/{self.run_id}/planning/{proposal_id}.json"
        with self.db.transaction():
            self._active()
            prior = self.db.connection.execute(
                "SELECT * FROM plan_proposals WHERE run_id=?", (str(self.run_id),)
            ).fetchone()
            if prior:
                if (prior["id"], prior["artifact_digest"], prior["artifact_bytes"]) != (
                    str(proposal_id),
                    digest,
                    len(raw),
                ):
                    raise StaleRecord("proposal identity has different content")
                self._artifact(prior)
                return
            if self.records.get(self.run_id)["phase"] != RunPhase.PLANNING.value:
                raise StaleRecord("proposal capture requires planning phase")
            self.records.intent(
                proposal_id,
                self.run_id,
                "proposal_capture",
                {"artifact_path": reference, "artifact_digest": digest, "artifact_bytes": len(raw)},
            )
        directory = self.db.paths.directory(f"runs/{self.run_id}/planning")
        _publish(directory / f"{proposal_id}.json", raw)
        with self.db.transaction() as connection:
            self._active()
            row = self.records.get(self.run_id)
            if row["phase"] != RunPhase.PLANNING.value:
                raise StaleRecord("proposal capture was fenced")
            verified_bytes(self.db.paths.root, reference, len(raw), digest)
            connection.execute(
                "INSERT INTO plan_proposals VALUES (?,?,1,?,?,?,?,0,NULL,NULL,NULL,NULL,NULL,NULL)",
                (str(proposal_id), str(self.run_id), str(proposal_id), reference, digest, len(raw)),
            )
            self.records.finish(proposal_id)
            self.coordinator._event("proposal_captured", str(proposal_id), datetime.now(UTC))

    def _artifact(self, row: sqlite3.Row) -> bytes:
        return verified_bytes(
            self.db.paths.root, row["artifact_path"], row["artifact_bytes"], row["artifact_digest"]
        )

    def _worker_briefs(
        self, graph: RunSpec, authority: AuthorityEnvelope, selections: dict[str, Selection]
    ) -> None:
        """Bound committed instructions, actual path framing and maximum handoff metadata."""
        tree = bounded_git(
            graph.repository, ("ls-tree", "-r", "-z", graph.base_revision), isolated_config=True
        )
        instructions: list[str] = []
        for record in tree.split(b"\0"):
            if not record:
                continue
            metadata, path = record.split(b"\t", 1)
            if path.rsplit(b"/", 1)[-1] == b"AGENTS.md":
                if metadata.split()[0] not in (b"100644", b"100755"):
                    raise SpecificationError(
                        "committed workspace instructions must be regular files"
                    )
                reference = os.fsdecode(path)
                v.relative_path(reference, "workspace instruction")
                instructions.append(reference)
        workspace = self.db.paths.root / f"runs/{self.run_id}/attempts/{UUID(int=0)}/workspace"
        for task in graph.tasks:
            brief = execution_brief(
                task.execution,
                workspace,
                graph.base_revision,
                tuple(instructions),
                container=selections[task.key].profile.container is not None,
            )
            provenance: list[dict[str, object]] = [
                {
                    "input_path": binding.input_path,
                    "producer_task": binding.dependency,
                    "producer_attempt": str(UUID(int=0)),
                    "artifact": binding.artifact,
                    "sha256": "0" * 64,
                    "size": MAX_FILE_BYTES,
                }
                for binding in task.artifact_inputs
            ]
            brief += "\n\n" + handoff_brief(list(task.dependencies), provenance)
            if len(brief.encode("utf-8")) > authority.specification.planning_limits.brief_bytes:
                raise SpecificationError("composed worker brief exceeds authorized byte limit")

    def validate(
        self, proposal_id: UUID, *, role_reservation: tuple[UUID, UUID, UUID] | None = None
    ) -> None:
        """Save independent structural/selection evidence; failed evidence remains failed."""
        if self.db.connection.in_transaction:
            raise SpecificationError("proposal validation requires independent transactions")
        operation = uuid4()
        with self.db.transaction():
            self._active()
            self._settled(role_reservation)
            row = self.records.proposal(self.run_id, proposal_id)
            if row["validation"] is not None:
                return
            self.records.intent(
                operation,
                self.run_id,
                "validation",
                {"proposal_id": str(proposal_id), "digest": row["artifact_digest"]},
            )
        authority = self.authority()
        try:
            # Use the unique-key bounded file parser, never JSON extracted from a transcript.
            self._artifact(row)
            proposal = load_proposal(self.db.paths.resolve(row["artifact_path"]), authority)
            graph = proposal_graph(proposal, authority)
            selections = select_graph(graph, self.config)
            self._worker_briefs(graph, authority, selections)
            selected = {key: value.to_mapping() for key, value in selections.items()}
            validation: dict[str, object] = {"valid": True, "adequacy": "requires_user_judgment"}
        except (ValueError, OSError) as error:
            with self.db.transaction() as connection:
                self._active()
                connection.execute(
                    "UPDATE plan_proposals SET validation=? WHERE id=? AND validation IS NULL",
                    (
                        bounded_json({"valid": False, "reason": type(error).__name__}).decode(),
                        str(proposal_id),
                    ),
                )
                self.records.finish(operation, failed=True)
                self.coordinator._event(
                    "proposal_validation_failed", str(proposal_id), datetime.now(UTC)
                )
            raise
        with self.db.transaction() as connection:
            self._active()
            self._settled(role_reservation)
            self._artifact(row)
            if self.authority() != authority:
                raise StaleRecord("planning authority changed during validation")
            current = self.records.get(self.run_id)
            self.records.transition(
                self.run_id, RunPhase.PLANNING, current["revision"], RunPhase.PROPOSAL_REVIEW
            )
            persist_selections(self.store, selections)
            changed = connection.execute(
                "UPDATE plan_proposals SET validation=?,graph=?,graph_digest=?,"
                "selections=?,revision=revision+1 "
                "WHERE id=? AND validation IS NULL AND revision=?",
                (
                    bounded_json(validation).decode(),
                    bounded_json(graph.to_mapping()).decode(),
                    graph.fingerprint(),
                    bounded_json(selected).decode(),
                    str(proposal_id),
                    row["revision"],
                ),
            )
            if changed.rowcount != 1:
                raise StaleRecord("proposal changed during validation")
            self.records.finish(operation)
            self.coordinator._event("proposal_validated", str(proposal_id), datetime.now(UTC))

    def accept(
        self,
        proposal_id: UUID,
        revision: int,
        digest: str,
        *,
        operator: str,
        automatic: bool = False,
    ) -> AdmittedSubmission:
        """Accept an exact validated revision atomically into the original admitted run."""
        return self._decide(
            proposal_id, revision, digest, operator=operator, accept=True, automatic=automatic
        )

    def review(self, proposal_id: UUID) -> dict[str, object]:
        """Read saved evidence without discovery, selection, migration or client execution."""
        authority = self.authority()
        row = self.records.proposal(self.run_id, proposal_id)
        self._artifact(row)
        result: dict[str, object] = {
            "run_id": str(self.run_id),
            "proposal_id": str(proposal_id),
            "revision": row["revision"],
            "digest": row["artifact_digest"],
            "graph_digest": row["graph_digest"],
            "phase": self.records.get(self.run_id)["phase"],
            "decision": row["decision"],
            "authority": authority.to_mapping(),
            "envelope_digest": authority.fingerprint(),
            "graph": None if row["graph"] is None else json.loads(row["graph"]),
            "selections": None if row["selections"] is None else json.loads(row["selections"]),
            "validation": None if row["validation"] is None else json.loads(row["validation"]),
            "limitations": [
                "Structural validation does not establish that the plan addresses the goal.",
                "Workers start from the recorded base; dependencies transfer declared artifacts.",
                "Runtime permission, version and composed-brief checks can still reject launch.",
            ],
        }
        bounded_json(result, max_bytes=4 * MAX_DOCUMENT_BYTES)
        return result

    def accepted_graph(self) -> RunSpec:
        """Load the frozen graph for the live owner, without reselecting profiles."""
        self._active()
        current = self.records.get(self.run_id)
        if current["phase"] != RunPhase.WORKER_EXECUTION.value:
            raise StaleRecord("worker execution requires an accepted graph")
        proposal = self.records.proposal(self.run_id, UUID(current["accepted_proposal_id"]))
        self._artifact(proposal)
        row = self.db.connection.execute(
            "SELECT specification,digest FROM run_submissions WHERE run_id=?", (str(self.run_id),)
        ).fetchone()
        if row is None or proposal["decision"] != "accepted":
            raise StaleRecord("accepted graph evidence is missing")
        graph = RunSpec.from_mapping(json.loads(row["specification"]), base_dir=Path("/"))
        compiled = proposal_graph(
            load_proposal(self.db.paths.resolve(proposal["artifact_path"]), self.authority()),
            self.authority(),
        )
        if (
            graph != compiled
            or graph.fingerprint() != row["digest"]
            or row["digest"] != current["accepted_graph_digest"]
            or row["digest"] != proposal["graph_digest"]
            or bounded_json(graph.to_mapping()).decode() != proposal["graph"]
        ):
            raise StaleRecord("accepted graph changed")
        return graph

    def reject(self, proposal_id: UUID, revision: int, digest: str, *, operator: str) -> None:
        self._decide(proposal_id, revision, digest, operator=operator, accept=False)

    def _saved(self) -> AdmittedSubmission:
        row = self.records.get(self.run_id)
        tasks = tuple(
            self.store.tasks.get(UUID(task["task_id"]))
            for task in self.db.connection.execute(
                "SELECT task_id FROM submitted_tasks WHERE run_id=? ORDER BY position",
                (str(self.run_id),),
            )
        )
        return AdmittedSubmission(
            self.store.runs.get(self.run_id), tasks, row["base_commit"], UUID(row["request_id"])
        )

    def _decide(
        self,
        proposal_id: UUID,
        revision: int,
        digest: str,
        *,
        operator: str,
        accept: bool,
        automatic: bool = False,
    ) -> AdmittedSubmission:
        if self.db.connection.in_transaction:
            raise SpecificationError("review decisions require independent transactions")
        v.text(operator, "review operator")
        v.boolean(automatic, "automatic acceptance")
        v.integer(revision, "review revision", minimum=0)
        bounded_json({"operator": operator})
        if not operator.strip() or type(revision) is not int:
            raise SpecificationError("review requires operator and exact integer revision")
        decision = "accepted" if accept else "rejected"
        row = self.records.proposal(self.run_id, proposal_id)
        if (row["revision"], row["artifact_digest"]) != (revision, digest):
            raise StaleRecord("review target does not match the saved proposal revision/digest")
        if row["decision"]:
            if (
                row["decision"] != decision
                or json.loads(row["decision_evidence"])["operator"] != operator
                or json.loads(row["decision_evidence"])["automatic"] != automatic
            ):
                raise StaleRecord("proposal already has a different decision")
            return self._saved()
        authority = self.authority()
        if (
            accept
            and automatic
            and authority.specification.acceptance_mode is not AcceptanceMode.VALIDATED
        ):
            raise SpecificationError("automatic acceptance was not authorized")
        operation = uuid4()
        with self.db.transaction():
            self._active()
            self._settled()
            current = self.records.get(self.run_id)
            if current["phase"] != RunPhase.PROPOSAL_REVIEW.value:
                raise StaleRecord("proposal is not pending review")
            self.records.intent(
                operation,
                self.run_id,
                "acceptance",
                {
                    "proposal_id": str(proposal_id),
                    "revision": revision,
                    "digest": digest,
                    "decision": decision,
                    "operator": operator,
                    "automatic": automatic,
                },
            )
        graph: RunSpec | None = None
        selections: dict[str, Selection] = {}
        if accept:
            if row["validation"] is None or json.loads(row["validation"]).get("valid") is not True:
                raise StaleRecord("acceptance requires successful independent validation")
            self._artifact(row)
            snapshot = inspect_repository(
                authority.specification.repository, authority.specification.base_revision
            )
            if (
                snapshot.repository != authority.specification.repository
                or snapshot.commit != authority.specification.base_revision
            ):
                raise StaleRecord("recorded planning base changed")
            graph = proposal_graph(
                load_proposal(self.db.paths.resolve(row["artifact_path"]), authority), authority
            )
            selections = select_graph(graph, self.config)
            self._worker_briefs(graph, authority, selections)
            if (
                graph.fingerprint() != row["graph_digest"]
                or bounded_json(graph.to_mapping()).decode() != row["graph"]
                or bounded_json(
                    {key: value.to_mapping() for key, value in selections.items()}
                ).decode()
                != row["selections"]
            ):
                raise StaleRecord("validated graph or selection evidence changed")
        with self.db.transaction() as connection:
            self._active()
            self._settled()
            if self.authority() != authority:
                raise StaleRecord("planning authority changed during acceptance")
            self._artifact(row)
            saved = self.records.proposal(self.run_id, proposal_id)
            if saved["decision"] is not None:
                if (
                    saved["decision"] == decision
                    and json.loads(saved["decision_evidence"])["operator"] == operator
                    and json.loads(saved["decision_evidence"])["automatic"] == automatic
                ):
                    self.records.finish(operation)
                    return self._saved()
                raise StaleRecord("concurrent review decision changed")
            if (
                saved["revision"],
                saved["artifact_digest"],
                saved["graph_digest"],
                saved["selections"],
            ) != (revision, digest, row["graph_digest"], row["selections"]):
                raise StaleRecord("proposal changed during acceptance")
            current = self.records.get(self.run_id)
            if accept:
                assert graph is not None
                if saved["validation"] != row["validation"] or saved["graph"] != row["graph"]:
                    raise StaleRecord("validation evidence changed during acceptance")
                run = self.store.runs.get(self.run_id)
                tasks = materialize_graph(
                    graph,
                    self.store,
                    run,
                    UUID(current["request_id"]),
                    current["base_commit"],
                    bool(current["source_dirty"]),
                    selections,
                    at=datetime.now(UTC),
                )
                for task, entry in zip(tasks, graph.tasks, strict=True):
                    connection.execute(
                        "INSERT INTO task_gates VALUES (?,?,?,?,NULL)",
                        (str(task.id), str(self.run_id), int(not entry.artifact_inputs), 1),
                    )
                connection.execute(
                    "UPDATE planning_runs SET accepted_proposal_id=?,accepted_graph_digest=? "
                    "WHERE run_id=?",
                    (str(proposal_id), graph.fingerprint(), str(self.run_id)),
                )
            self.records.transition(
                self.run_id,
                RunPhase.PROPOSAL_REVIEW,
                current["revision"],
                RunPhase.WORKER_EXECUTION if accept else RunPhase.REJECTED,
            )
            connection.execute(
                "UPDATE plan_proposals SET decision=?,decision_evidence=? "
                "WHERE id=? AND decision IS NULL",
                (
                    decision,
                    bounded_json(
                        {
                            "operator": operator,
                            "automatic": automatic,
                            "mode": authority.specification.acceptance_mode.value,
                            "operation_id": str(operation),
                        }
                    ).decode(),
                    str(proposal_id),
                ),
            )
            if not accept:
                self.store.runs.transition(
                    self.store.runs.get(self.run_id), RunState.CANCELLED, at=datetime.now(UTC)
                )
            self.records.finish(operation)
            self.coordinator._event("proposal_" + decision, str(proposal_id), datetime.now(UTC))
            return self._saved()
