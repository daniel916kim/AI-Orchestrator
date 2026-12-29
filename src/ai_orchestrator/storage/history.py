"""Bounded read snapshots shared by IPC inspection and offline presentation."""

import json
from dataclasses import asdict
from uuid import UUID

from ai_orchestrator.transport.transcripts import retention_snapshot

from .accounting import elapsed_checkpoint, usage_summary
from .codec import encode
from .repositories import Store


def client_identity(store: Store, attempt_id: UUID) -> dict[str, object]:
    """Stored profile evidence only; never discover executables while reading history."""
    attempt = store.attempts.get(attempt_id)
    profile = store.profiles.get(attempt.profile_id)
    identity = store.db.connection.execute(
        "SELECT payload FROM events WHERE attempt_id=? AND kind='diagnostic' "
        "AND source='engine' AND json_extract(payload,'$.code')='client_identity' "
        "ORDER BY id LIMIT 1",
        (str(attempt_id),),
    ).fetchone()
    runtime = (
        json.loads(json.loads(identity[0])["message"])
        if identity
        else {
            "version": None,
            "manual_input_verified": False,
            "manual_completion_confirmation": False,
        }
    )
    return {
        **runtime,
        "role": store.tasks.get(attempt.owner.task_id).role.value,
        "profile": profile.name,
        "adapter": profile.adapter_kind,
        "tested_versions": list(profile.tested_versions),
        "declared_capabilities": json.loads(encode(profile))["record"]["capabilities"],
    }


def interventions(store: Store, run_id: UUID) -> dict[str, int]:
    tables = {
        r[0]
        for r in store.db.connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }
    counts = {}
    for table, condition in (
        ("input_requests", "status='pending'"),
        ("inspection_requests", "status='pending'"),
        ("coordinator_requests", "resolved=0"),
    ):
        if "recovery_records" in tables:
            condition += (
                " AND NOT EXISTS (SELECT 1 FROM recovery_records rr "
                f"WHERE rr.resource_kind='{table}' AND rr.resource_id={table}.id)"
            )
        counts[table] = (
            store.db.connection.execute(
                f"SELECT count(*) FROM {table} WHERE run_id=? AND {condition}", (str(run_id),)
            ).fetchone()[0]
            if table in tables
            else 0
        )
    return counts


def list_runs(store: Store, after: str = "") -> list[dict[str, object]]:
    """Preserve legacy run records while adding bounded aggregate counts."""
    page: list[dict[str, object]] = []
    size = 0
    for row in store.db.connection.execute(
        "SELECT id,payload FROM runs WHERE id>? ORDER BY id LIMIT 64", (after,)
    ):
        item = json.loads(row["payload"])
        item["counts"] = {
            table: dict(
                store.db.connection.execute(
                    f"SELECT state,count(*) FROM {table} WHERE run_id=? GROUP BY state",
                    (row["id"],),
                ).fetchall()
            )
            for table in ("tasks", "sessions")
        }
        item["pending_interventions"] = interventions(store, UUID(row["id"]))
        item["planning"] = planning_summary(store, UUID(row["id"]))
        item["clients"] = [
            {
                "profile": profile.name,
                "adapter": profile.adapter_kind,
                "tested_versions": list(profile.tested_versions),
            }
            for profile in (
                store.profiles.get(UUID(r[0]))
                for r in store.db.connection.execute(
                    "SELECT DISTINCT profile_id FROM attempts WHERE run_id=? LIMIT 64",
                    (row["id"],),
                )
            )
        ]
        size += len(json.dumps(item, ensure_ascii=True).encode())
        if size > 240 * 1024:
            break
        page.append(item)
    return page


def _bound_snapshot(result: dict[str, object]) -> None:
    """Leave room for the IPC envelope; explicitly disclose omitted collection tails."""
    existing = result.get("omitted", {})
    assert isinstance(existing, dict)
    omitted: dict[str, int] = existing
    result["omitted"] = omitted
    while len(json.dumps(result, ensure_ascii=True).encode()) > 240 * 1024:
        collections = [
            (key, value) for key, value in result.items() if isinstance(value, list) and value
        ]
        if not collections:
            raise ValueError("history record exceeds presentation limit")
        key, values = max(collections, key=lambda pair: len(json.dumps(pair[1], ensure_ascii=True)))
        values.pop()
        omitted[key] = omitted.get(key, 0) + 1


def inspect_run(store: Store, run_id: UUID) -> dict[str, object]:
    connection = store.db.connection
    # Keep state and the replay high-water mark in the same committed snapshot.
    connection.execute("SAVEPOINT history_snapshot")
    try:
        run = store.runs.get(run_id)
        result: dict[str, object] = {"run": json.loads(encode(run))}
        from ai_orchestrator.orchestration.maintenance import deletion_history

        result["content_deletions"] = deletion_history(store, run_id)
        for table in ("tasks", "attempts", "sessions", "artifacts", "input_requests"):
            result[table] = [
                json.loads(row[0])
                for row in connection.execute(
                    f"SELECT payload FROM {table} WHERE run_id=? ORDER BY id "
                    f"LIMIT {128 if table in ('attempts', 'sessions') else 64}",
                    (str(run_id),),
                )
            ]
        deletions = result["content_deletions"]
        assert isinstance(deletions, list)
        deleted = {row["resource_id"] for row in deletions}
        artifacts = result["artifacts"]
        assert isinstance(artifacts, list)
        for artifact in artifacts:
            if "artifact:" + artifact["record"]["id"] in deleted:
                artifact.update(content_available=False, missing_reason="explicit_cleanup")
        result["profiles"] = [
            json.loads(encode(store.profiles.get(UUID(row[0]))))
            for row in connection.execute(
                "SELECT DISTINCT profile_id FROM attempts WHERE run_id=? LIMIT 64", (str(run_id),)
            )
        ]
        tables = {
            row[0]
            for row in connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
        }
        result["transcript_retention"] = [
            {
                "session_id": row[0],
                **retention_snapshot(store.db.paths.root / "transcripts" / row[0]),
            }
            for row in connection.execute(
                "SELECT id FROM sessions WHERE run_id=? ORDER BY id LIMIT 128", (str(run_id),)
            )
        ]
        result["usage_summary"] = usage_summary(store, run_id)
        result["planning"] = planning_summary(store, run_id)
        if "planning_runs" in tables:
            result["role_usage"] = {
                role: usage_summary(store, run_id, role=role)
                for role in ("planner", "worker", "synthesis")
            }
            for table in ("role_executions", "planning_operations", "run_syntheses"):
                if table not in tables:
                    continue
                records = [
                    dict(row)
                    for row in connection.execute(
                        f"SELECT * FROM {table} WHERE run_id=? ORDER BY rowid LIMIT 128",
                        (str(run_id),),
                    )
                ]
                for record in records:
                    for field in ("selection", "provenance", "evidence", "context"):
                        if isinstance(record.get(field), str):
                            record[field] = json.loads(record[field])
                if table == "run_syntheses":
                    from ai_orchestrator.orchestration.handoffs import verified_bytes

                    for record in records:
                        if record["state"] == "succeeded" and record["artifact_path"]:
                            try:
                                raw = verified_bytes(
                                    store.db.paths.root,
                                    record["artifact_path"],
                                    record["artifact_bytes"],
                                    record["artifact_digest"],
                                )
                                record["narrative"] = json.loads(raw)
                                record["narrative_source"] = "model_authored"
                            except (OSError, ValueError, RecursionError):
                                record["content_unavailable"] = "missing_unsafe_or_changed"
                result[table] = records
        result["active_time"] = [
            {
                "attempt_id": row[0],
                **elapsed_checkpoint(
                    store,
                    row[0],
                    owner_lost="recovery_records" in tables
                    and bool(
                        connection.execute(
                            "SELECT 1 FROM recovery_records WHERE attempt_id=? LIMIT 1", (row[0],)
                        ).fetchone()
                    ),
                ),
            }
            for row in connection.execute(
                "SELECT id FROM attempts WHERE run_id=? ORDER BY id LIMIT 128", (str(run_id),)
            ).fetchall()
        ]
        if "recovery_records" in tables:
            from .recovery import RecoveryRepository

            result["recovery"] = RecoveryRepository(store.db).inspect(run_id=str(run_id))
            requests = result["input_requests"]
            assert isinstance(requests, list)
            for request in requests:
                request.update(
                    _request_availability(store, "input_requests", request["record"]["id"])
                )
        result["pending_interventions"] = interventions(store, run_id)
        result["clients"] = [
            {
                "attempt_id": row["id"],
                "task_id": row["task_id"],
                "session_id": row["session_id"],
                **client_identity(store, UUID(row["id"])),
            }
            for row in connection.execute(
                "SELECT a.id,a.task_id,s.id AS session_id FROM attempts a "
                "LEFT JOIN sessions s ON s.attempt_id=a.id "
                "WHERE a.run_id=? ORDER BY a.id LIMIT 64",
                (str(run_id),),
            )
        ]
        if "inspection_requests" in tables:
            result["inspection_requests"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM inspection_requests WHERE run_id=? ORDER BY rowid LIMIT 128",
                    (str(run_id),),
                )
            ]
            result["manual_controls"] = [
                {"session_id": row[0], "cursor": row[1], **json.loads(row[2])}
                for row in connection.execute(
                    "SELECT session_id,id,payload FROM events WHERE run_id=? "
                    "AND kind='manual_control_observed' AND id IN "
                    "(SELECT max(id) FROM events WHERE run_id=? "
                    "AND kind='manual_control_observed' GROUP BY session_id) ORDER BY id LIMIT 64",
                    (str(run_id), str(run_id)),
                )
            ]
            result["manual_completion_intents"] = [
                {
                    "event_id": row[0],
                    "session_id": row[1],
                    **json.loads(json.loads(row[2])["message"]),
                }
                for row in connection.execute(
                    "SELECT id,session_id,payload FROM events WHERE run_id=? AND source='operator' "
                    "AND kind='diagnostic' "
                    "AND json_extract(payload,'$.code')='manual_completion_intent' "
                    "AND json_valid(json_extract(payload,'$.message')) ORDER BY id LIMIT 64",
                    (str(run_id),),
                )
            ]
            result["input_deliveries"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT d.* FROM input_deliveries d JOIN sessions s ON s.id=d.session_id "
                    "WHERE s.run_id=? ORDER BY d.rowid LIMIT 128",
                    (str(run_id),),
                )
            ]
        if "inspection_requests" in tables:
            counts = {
                "manual_controls": connection.execute(
                    "SELECT count(DISTINCT session_id) FROM events WHERE run_id=? "
                    "AND kind='manual_control_observed'",
                    (str(run_id),),
                ).fetchone()[0],
                "manual_completion_intents": connection.execute(
                    "SELECT count(*) FROM events WHERE run_id=? AND source='operator' "
                    "AND kind='diagnostic' "
                    "AND json_extract(payload,'$.code')='manual_completion_intent' "
                    "AND json_valid(json_extract(payload,'$.message'))",
                    (str(run_id),),
                ).fetchone()[0],
                "inspection_requests": connection.execute(
                    "SELECT count(*) FROM inspection_requests WHERE run_id=?", (str(run_id),)
                ).fetchone()[0],
                "input_deliveries": connection.execute(
                    "SELECT count(*) FROM input_deliveries d JOIN sessions s ON s.id=d.session_id "
                    "WHERE s.run_id=?",
                    (str(run_id),),
                ).fetchone()[0],
            }
            result["omitted"] = {
                key: count - len(values)
                for key, count in counts.items()
                if isinstance(values := result[key], list) and count > len(values)
            }
        result["limitations"] = [
            "Registered Codex exec and Claude print modes do not support manual input or resume.",
            "Input writes may have uncertain consumption and must never be replayed.",
            "Client output may echo sensitive input; replay is escaped, not redacted.",
            "Operator decisions do not establish artifact, check, or cleanup success.",
        ]
        if "submitted_tasks" in tables:
            result["graph"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT task_id,task_key,position,topological_position,specification "
                    "FROM submitted_tasks "
                    "WHERE run_id=? ORDER BY position LIMIT 64",
                    (str(run_id),),
                )
            ]
            graph = result["graph"]
            assert isinstance(graph, list)
            for task in graph:
                definition = json.loads(task.pop("specification"))
                task.update(
                    {
                        key: definition.get(key, [])
                        for key in ("dependencies", "artifact_inputs", "artifact_paths", "checks")
                    }
                )
            submission = connection.execute(
                "SELECT specification_version,digest,base_commit,repository,source_dirty,"
                "specification "
                "FROM run_submissions WHERE run_id=?",
                (str(run_id),),
            ).fetchone()
            result["submission"] = dict(submission) if submission else None
            if submission:
                metadata = result["submission"]
                assert isinstance(metadata, dict)
                result["combined_checks"] = json.loads(metadata.pop("specification")).get(
                    "combined_checks", []
                )
        if "client_selections" in tables:
            result["client_selections"] = [
                {"task_id": row["task_id"], **json.loads(row["evidence"])}
                for row in connection.execute(
                    "SELECT s.task_id,s.evidence FROM client_selections s "
                    "JOIN submitted_tasks t ON t.task_id=s.task_id "
                    "WHERE t.run_id=? ORDER BY t.position LIMIT 64",
                    (str(run_id),),
                )
            ]
        if "coordinators" in tables:
            owner = connection.execute(
                "SELECT owner_id FROM coordinators WHERE run_id=?", (str(run_id),)
            ).fetchone()
            if owner:
                from ai_orchestrator.orchestration.coordinator import Coordinator

                plan, aggregate, capacity = Coordinator(store, run_id, UUID(owner[0])).inspect()
                result["scheduling"] = {
                    "ready": list(map(str, plan.ready)),
                    "dispatch": list(map(str, plan.dispatch)),
                    "blocked": [
                        {"task_id": str(r.task_id), "reason": r.reason} for r in plan.blocked
                    ],
                    "waiting": [
                        {"task_id": str(r.task_id), "reason": r.reason} for r in plan.waiting
                    ],
                    "aggregate": asdict(aggregate),
                    "capacity": asdict(capacity),
                }
            result["reservations"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM dispatch_reservations WHERE run_id=? ORDER BY rowid LIMIT 128",
                    (str(run_id),),
                )
            ]
        result["startup_retries"] = (
            [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM startup_retries WHERE run_id=? LIMIT 64", (str(run_id),)
                )
            ]
            if "startup_retries" in tables
            else []
        )
        result["cleanup"] = [
            store.events.list(run_id, after_id=row[0] - 1, limit=1)[0].to_dict()
            for row in connection.execute(
                "SELECT max(id) FROM events WHERE run_id=? AND kind='cleanup_observed' "
                "GROUP BY attempt_id",
                (str(run_id),),
            )
        ]
        result["validation"] = [
            store.events.list(run_id, after_id=row[0] - 1, limit=1)[0].to_dict()
            for row in connection.execute(
                "SELECT id FROM events WHERE run_id=? AND kind IN "
                "('validation_started','validation_finished') ORDER BY id LIMIT 128",
                (str(run_id),),
            )
        ]
        # Table discovery preserves read-only access to unmigrated Phase 2 history.
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name='coordinator_requests'"
        ).fetchone():
            result["coordinator_requests"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT id,run_id,task_id,question,claim_owner,claimed_at,resolved,"
                    "created_at,resolved_at "
                    "FROM coordinator_requests WHERE run_id=? ORDER BY created_at LIMIT 64",
                    (str(run_id),),
                )
            ]
            result["handoffs"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT id,task_id,attempt_id,artifact_id,path,size,sha256 "
                    "FROM handoff_snapshots WHERE run_id=? ORDER BY rowid LIMIT 256",
                    (str(run_id),),
                )
            ]
            result["input_gates"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT * FROM task_gates WHERE run_id=? ORDER BY task_id LIMIT 64",
                    (str(run_id),),
                )
            ]
            result["handoff_deliveries"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT d.* FROM handoff_deliveries d JOIN dispatch_reservations r "
                    "ON r.id=d.dispatch_id WHERE r.run_id=? ORDER BY d.rowid LIMIT 4096",
                    (str(run_id),),
                )
            ]
        if "run_validations" in tables:
            for table in ("run_validations", "combined_check_results", "run_reports"):
                result[table] = [
                    dict(row)
                    for row in connection.execute(
                        f"SELECT * FROM {table} WHERE run_id=? ORDER BY rowid LIMIT 128",
                        (str(run_id),),
                    )
                ]
            checks = result["combined_check_results"]
            assert isinstance(checks, list)
            for check in checks:
                for key in ("definition", "evidence"):
                    check[key] = json.loads(check[key])
        if connection.execute("SELECT 1 FROM sqlite_master WHERE name='integrations'").fetchone():
            for table in ("integrations", "integration_steps", "change_bundles"):
                result[table] = [
                    dict(row)
                    for row in connection.execute(
                        f"SELECT * FROM {table} WHERE run_id=? ORDER BY rowid LIMIT 128",
                        (str(run_id),),
                    )
                ]
            result["unapplied_bundles"] = [
                dict(row)
                for row in connection.execute(
                    "SELECT b.* FROM change_bundles b WHERE b.run_id=? AND NOT EXISTS "
                    "(SELECT 1 FROM integration_steps s WHERE s.attempt_id=b.attempt_id "
                    "AND s.state='applied') ORDER BY b.rowid LIMIT 64",
                    (str(run_id),),
                )
            ]
        if "recovery_records" in tables:
            for kind in ("inspection_requests", "coordinator_requests"):
                collection = result.get(kind, [])
                assert isinstance(collection, list)
                for request in collection:
                    request.update(_request_availability(store, kind, request["id"]))
        omitted = result.setdefault("omitted", {})
        assert isinstance(omitted, dict)
        for key, table in (
            ("tasks", "tasks"),
            ("attempts", "attempts"),
            ("sessions", "sessions"),
            ("artifacts", "artifacts"),
            ("input_requests", "input_requests"),
            ("clients", "attempts"),
            ("active_time", "attempts"),
            ("transcript_retention", "sessions"),
            ("reservations", "dispatch_reservations"),
            ("role_executions", "role_executions"),
            ("planning_operations", "planning_operations"),
        ):
            values = result.get(key)
            if table in tables and isinstance(values, list):
                count = connection.execute(
                    f"SELECT count(*) FROM {table} WHERE run_id=?", (str(run_id),)
                ).fetchone()[0]
                if count > len(values):
                    omitted[key] = count - len(values)
        result["last_event_id"] = connection.execute(
            "SELECT coalesce(max(id),0) FROM events WHERE run_id=?", (str(run_id),)
        ).fetchone()[0]
        _bound_snapshot(result)
        return result
    finally:
        connection.execute("RELEASE SAVEPOINT history_snapshot")


def _request_availability(store: Store, kind: str, identity: str) -> dict[str, object]:
    row = store.db.connection.execute(
        "SELECT id FROM recovery_records WHERE resource_kind=? AND resource_id=?", (kind, identity)
    ).fetchone()
    return {
        "live_route_available": row is None,
        "unavailable_reason": "supervisor_lost_request_non_actionable" if row else None,
        "recovery_id": row[0] if row else None,
    }


def planning_summary(store: Store, run_id: UUID) -> dict[str, object] | None:
    """Small saved provenance view, including on unmigrated offline databases."""
    connection = store.db.connection
    if not connection.execute("SELECT 1 FROM sqlite_master WHERE name='planning_runs'").fetchone():
        return None
    row = connection.execute(
        "SELECT * FROM planning_runs WHERE run_id=?", (str(run_id),)
    ).fetchone()
    if row is None:
        return None
    envelope = json.loads(row["envelope"])
    spec = envelope["specification"]
    proposal = connection.execute(
        "SELECT id,revision,artifact_digest,graph_digest,validation,decision,decision_evidence "
        "FROM plan_proposals WHERE run_id=?",
        (str(run_id),),
    ).fetchone()
    saved = dict(proposal) if proposal else None
    if saved:
        for key in ("validation", "decision_evidence"):
            saved[key] = json.loads(saved[key]) if saved[key] is not None else None
    synthesis = None
    if connection.execute("SELECT 1 FROM sqlite_master WHERE name='run_syntheses'").fetchone():
        item = connection.execute(
            "SELECT state,execution_outcome,checkpoint,reason,context_digest,artifact_digest "
            "FROM run_syntheses WHERE run_id=?",
            (str(run_id),),
        ).fetchone()
        synthesis = dict(item) if item else None
    outcomes = [
        dict(item)
        for item in connection.execute(
            "SELECT role,state,count(*) AS count FROM tasks WHERE run_id=? GROUP BY role,state",
            (str(run_id),),
        )
    ]
    return {
        "role_outcomes": outcomes,
        "payload_version": row["payload_version"],
        "phase": row["phase"],
        "revision": row["revision"],
        "pending_review": row["phase"] == "proposal_review",
        "envelope_digest": row["envelope_digest"],
        "accepted_graph_digest": row["accepted_graph_digest"],
        "acceptance_mode": spec["acceptance_mode"],
        "limits": spec["limits"],
        "planning_limits": spec["planning_limits"],
        "planner": spec["planner"],
        "synthesis": spec["synthesis"],
        "maximum_active_seconds": envelope["maximum_active_seconds"],
        "proposal": saved,
        "synthesis_outcome": synthesis,
    }


def inspect_plan(store: Store, run_id: UUID) -> dict[str, object]:
    """Verify saved proposal bytes without executable discovery or a live owner."""
    from ai_orchestrator.orchestration.handoffs import verified_bytes

    connection = store.db.connection
    connection.execute("SAVEPOINT plan_snapshot")
    try:
        store.runs.get(run_id)
        summary = planning_summary(store, run_id)
        if summary is None:
            raise ValueError("run has no planning evidence")
        row = connection.execute(
            "SELECT * FROM plan_proposals WHERE run_id=?", (str(run_id),)
        ).fetchone()
        authority = connection.execute(
            "SELECT envelope FROM planning_runs WHERE run_id=?", (str(run_id),)
        ).fetchone()
        result = {"run_id": str(run_id), **summary, "authority": json.loads(authority[0])}
        if row:
            raw = verified_bytes(
                store.db.paths.root,
                row["artifact_path"],
                row["artifact_bytes"],
                row["artifact_digest"],
            )
            try:
                proposal = json.loads(raw)
                json.dumps(proposal, allow_nan=False)
                content: dict[str, object] = {"saved_proposal": proposal}
            except (ValueError, RecursionError):
                content = {"proposal_text": raw.decode("utf-8", "replace")}
            result.update(
                **content,
                proposal_id=row["id"],
                revision=row["revision"],
                digest=row["artifact_digest"],
                graph_digest=row["graph_digest"],
                validation=json.loads(row["validation"]) if row["validation"] else None,
                decision=row["decision"],
                artifact_path=row["artifact_path"],
                graph=json.loads(row["graph"]) if row["graph"] else None,
                selections=json.loads(row["selections"]) if row["selections"] else None,
            )
        result["limitations"] = [
            "Structural validation does not establish that the plan addresses the goal.",
            "Workers start from the recorded base; dependencies transfer declared artifacts.",
            "Runtime launch checks still apply; review is separate from client input.",
        ]
        # Large saved sections remain available in exports; never send an oversized frame.
        omitted: dict[str, int] = {}
        for key in ("saved_proposal", "proposal_text", "authority", "selections", "graph"):
            if len(json.dumps(result, ensure_ascii=True).encode()) <= 240 * 1024:
                break
            if key in result:
                result.pop(key)
                omitted[key] = 1
        result["omitted"] = omitted
        _bound_snapshot(result)
        return result
    finally:
        connection.execute("RELEASE SAVEPOINT plan_snapshot")
