"""Local evidence export and journalled, exact-resource deletion. Never run clients."""

import fcntl
import hashlib
import json
import os
import re
import sqlite3
import stat
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

from ai_orchestrator.domain.validation import relative_path
from ai_orchestrator.storage.database import Database
from ai_orchestrator.storage.history import inspect_run
from ai_orchestrator.storage.paths import DataPaths, require_private
from ai_orchestrator.storage.repositories import Store
from ai_orchestrator.transport.transcripts import retention_snapshot

from .ipc import AlreadyRunning, Ownership
from .reconciliation import Reconciliation
from .recovery_git import inspect_integration, inspect_workspace
from .workspaces import git

MAX_FILE = 128 * 1024 * 1024
MAX_EXPORT = 1024 * 1024 * 1024
MAX_FILES = 8192
TERMINAL = {"succeeded", "failed", "cancelled", "interrupted"}


class MaintenanceError(ValueError):
    """A refusal whose fixed message is safe to show: it never echoes stored content."""


@contextmanager
def maintenance_lock(state: Path, *, exclusive: bool) -> Iterator[None]:
    """Lock the existing state directory inode; read-only previews create no files."""
    require_private(state, directory=True)
    descriptor = os.open(state, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        try:
            fcntl.flock(descriptor, (fcntl.LOCK_EX if exclusive else fcntl.LOCK_SH) | fcntl.LOCK_NB)
        except BlockingIOError:
            raise MaintenanceError("another export or cleanup is using this state") from None
        yield
    finally:
        os.close(descriptor)


@contextmanager
def _parent(root: Path, reference: str) -> Iterator[tuple[int, str]]:
    relative_path(reference, "owned content")
    current = os.open(root, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        parts = Path(reference).parts
        for part in parts[:-1]:
            child = os.open(part, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=current)
            os.close(current)
            current = child
        yield current, parts[-1]
    finally:
        os.close(current)


def _read(root: Path, reference: str, limit: int = MAX_FILE) -> bytes:
    with _parent(root, reference) as (parent, name):
        descriptor = os.open(name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent)
    with os.fdopen(descriptor, "rb") as stream:
        before = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_uid != os.getuid()
            or before.st_size > limit
        ):
            raise ValueError("content is foreign, aliased, special or oversized")
        data = stream.read(limit + 1)
        after = os.fstat(stream.fileno())
        if len(data) > limit or (
            before.st_dev,
            before.st_ino,
            before.st_size,
            before.st_mtime_ns,
            before.st_ctime_ns,
        ) != (after.st_dev, after.st_ino, after.st_size, after.st_mtime_ns, after.st_ctime_ns):
            raise ValueError("content changed while reading")
        return data


def _identity(root: Path, reference: str) -> list[int]:
    with _parent(root, reference) as (parent, name):
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
    if not (stat.S_ISDIR(info.st_mode) or stat.S_ISREG(info.st_mode)) or info.st_uid != os.getuid():
        raise ValueError("resource is redirected or foreign")
    return [info.st_dev, info.st_ino]


def _write(path: Path, data: bytes, *, dir_fd: int | None = None) -> None:
    with os.fdopen(
        os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW, 0o600, dir_fd=dir_fd),
        "wb",
    ) as stream:
        stream.write(data)
        stream.flush()
        os.fsync(stream.fileno())


def _publish(stage: Path, destination: Path, digest: bytes) -> None:
    """Confine publication to the newly reserved directory even if its path moves."""
    with _parent(destination.parent, destination.name) as (parent, name):
        os.mkdir(name, mode=0o700, dir_fd=parent)
        descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        try:
            identity = os.fstat(descriptor)

            def unchanged() -> None:
                current = os.stat(name, dir_fd=parent, follow_symlinks=False)
                if not stat.S_ISDIR(current.st_mode) or (current.st_dev, current.st_ino) != (
                    identity.st_dev,
                    identity.st_ino,
                ):
                    raise MaintenanceError("export destination changed during publication")

            source = os.open(stage, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                for child in os.listdir(source):
                    os.rename(child, child, src_dir_fd=source, dst_dir_fd=descriptor)
            finally:
                os.close(source)
            unchanged()
            _write(Path("COMPLETE"), digest, dir_fd=descriptor)
            os.fsync(descriptor)
            unchanged()
            os.fsync(parent)
        finally:
            os.close(descriptor)


def _json(value: object) -> bytes:
    return (json.dumps(value, ensure_ascii=True, indent=2, allow_nan=False) + "\n").encode()


def _tables(db: Database) -> set[str]:
    return {
        r[0] for r in db.connection.execute("SELECT name FROM sqlite_master WHERE type='table'")
    }


def deletion_history(store: Store, run_id: UUID) -> list[dict[str, Any]]:
    if "data_cleanup" not in _tables(store.db):
        return []
    return [
        dict(row) | {"content_available": False, "missing_reason": "explicit_cleanup"}
        for row in store.db.connection.execute(
            "SELECT resource_id,state,requested_at,completed_at FROM data_cleanup WHERE run_id=? "
            "ORDER BY resource_id",
            (str(run_id),),
        )
    ]


def require_no_pending_cleanup(store: Store) -> None:
    if (
        "data_cleanup" in _tables(store.db)
        and store.db.connection.execute(
            "SELECT 1 FROM data_cleanup WHERE state='intent' LIMIT 1"
        ).fetchone()
    ):
        raise MaintenanceError("resume explicit data cleanup before starting the supervisor")


def _references(value: object) -> Iterator[str]:
    if isinstance(value, dict):
        for key, item in value.items():
            if key in {
                "report_path",
                "manifest_path",
                "evidence_path",
                "storage_path",
                "patch_path",
            }:
                if isinstance(item, str):
                    yield item
            elif key not in {"answer_path", "credential_volume", "executable", "arguments"}:
                yield from _references(item)
    elif isinstance(value, list):
        for item in value:
            yield from _references(item)


def _scrub(value: Any) -> Any:
    """Omit launch/authentication configuration and private clarification answers."""
    if isinstance(value, dict):
        return {
            key: _scrub(item)
            for key, item in value.items()
            if key
            not in {
                "answer_path",
                "credential_volume",
                "executable",
                "arguments",
                "socket",
                "python_executable",
                "client_executable",
            }
        }
    if isinstance(value, list):
        return [_scrub(item) for item in value]
    return value


def export_run(
    state: Path, run_id: UUID, destination: Path, *, transcripts: bool = False
) -> dict[str, Any]:
    """Publish a new private directory only after all evidence has been written/verified."""
    state, destination = state.absolute(), destination.absolute()
    # Existing destinations are always rejected, including symlinks. No overwrite mode.
    require_private(destination.parent, directory=True)
    if destination.exists() or destination.is_symlink() or destination.is_relative_to(state):
        raise MaintenanceError("export requires a new destination outside state")
    with (
        maintenance_lock(state, exclusive=True),
        tempfile.TemporaryDirectory(prefix=".export-", dir=destination.parent) as temporary,
    ):
        stage = Path(temporary)
        stage.chmod(0o700)
        started = time.monotonic()

        def backup_progress(status: int, remaining: int, pages: int) -> None:
            if time.monotonic() - started > 300 or pages * 4096 > MAX_EXPORT:
                raise MaintenanceError("database snapshot exceeds maintenance bound")

        # Backup is internal only: exporting the whole DB would disclose unrelated runs/answers.
        backup = stage / "state.sqlite3"
        _write(backup, b"")
        with Database(state, read_only=True) as source, sqlite3.connect(backup) as target:
            source.connection.backup(target, pages=256, progress=backup_progress)
        # Open the snapshot with the original data root for existing history readers.
        with Database(stage, read_only=True) as snapshot:
            snapshot.paths = DataPaths(state)
            store = Store(snapshot)
            history = inspect_run(store, run_id)
            cursor = history["last_event_id"]
            partial = store.runs.get(run_id).state not in TERMINAL
            manifest: dict[str, Any] = {
                "schema_version": 1,
                "run_id": str(run_id),
                "created_at": datetime.now(UTC).isoformat(),
                "partial": partial,
                "last_event_id": cursor,
                "transcripts_included": transcripts,
                "transcript_retention": {
                    row[0]: retention_snapshot(state / "transcripts" / row[0])
                    for row in snapshot.connection.execute(
                        "SELECT id FROM sessions WHERE run_id=? ORDER BY rowid", (str(run_id),)
                    )
                },
                "files": [],
                "missing_content": [],
                "limitations": [
                    "Output and artifacts can contain secrets; content is not redacted.",
                    "Live files are observed after the SQLite snapshot and may change.",
                    "This is evidence only; no import, execution or publication.",
                ],
            }
            total = 0
            references: set[str] = set()
            expected: dict[str, str] = {}

            def put(name: str, data: bytes, source_reference: str | None = None) -> None:
                nonlocal total
                if time.monotonic() - started > 300:
                    raise MaintenanceError("export exceeds maintenance deadline")
                total += len(data)
                if total > MAX_EXPORT or len(manifest["files"]) >= MAX_FILES:
                    raise MaintenanceError("export exceeds byte/file bound")
                _write(stage / name, data)
                digest = hashlib.sha256(data).hexdigest()
                if hashlib.sha256((stage / name).read_bytes()).hexdigest() != digest:
                    raise ValueError("export digest verification failed")
                manifest["files"].append(
                    {
                        "path": name,
                        "size": len(data),
                        "sha256": digest,
                        "source_reference": source_reference,
                    }
                )

            put("history.json", _json(_scrub(history)))
            # Stream complete run-scoped durable evidence, independent of IPC presentation caps.
            # Never include start-request specs for other runs or stored private answer paths.
            for table in sorted(
                _tables(snapshot)
                - {
                    "sqlite_sequence",
                    "schema_migrations",
                    "client_profiles",
                    "supervisor_instances",
                }
            ):
                columns = {r[1] for r in snapshot.connection.execute(f"PRAGMA table_info({table})")}
                if "run_id" in columns:
                    query = f"SELECT * FROM {table} WHERE run_id=? ORDER BY rowid"
                elif table == "runs":
                    query = "SELECT * FROM runs WHERE id=?"
                elif table == "input_deliveries":
                    query = (
                        "SELECT d.* FROM input_deliveries d JOIN sessions s ON s.id=d.session_id "
                        "WHERE s.run_id=? ORDER BY d.rowid"
                    )
                elif table == "handoff_deliveries":
                    query = (
                        "SELECT h.* FROM handoff_deliveries h JOIN dispatch_reservations d "
                        "ON d.id=h.dispatch_id WHERE d.run_id=? ORDER BY h.rowid"
                    )
                elif table in {"client_selections", "handoff_failures"}:
                    query = (
                        f"SELECT c.* FROM {table} c JOIN tasks t ON t.id=c.task_id "
                        "WHERE t.run_id=? ORDER BY c.rowid"
                    )
                elif table == "recovery_events":
                    query = (
                        "SELECT e.* FROM recovery_events e JOIN recovery_records r "
                        "ON r.id=e.recovery_id WHERE r.run_id=? ORDER BY e.rowid"
                    )
                else:
                    continue
                page: list[dict[str, Any]] = []
                page_bytes, number = 0, 0
                for row in snapshot.connection.execute(query, (str(run_id),)):
                    record = dict(row)
                    for key in (
                        "payload",
                        "specification",
                        "evidence",
                        "plan",
                        "definition",
                        "envelope",
                        "selection",
                        "provenance",
                        "context",
                        "graph",
                        "selections",
                        "validation",
                        "decision_evidence",
                    ):
                        if isinstance(record.get(key), str):
                            try:
                                record[key] = json.loads(record[key])
                            except ValueError:
                                pass
                    record = _scrub(record)
                    references.update(_references(record))
                    if table == "run_reports":
                        references.add(record["path"])
                        expected[record["path"]] = record["sha256"]
                    elif table == "handoff_snapshots":
                        expected[record["storage_path"]] = record["sha256"]
                    elif table == "change_bundles":
                        expected[record["manifest_path"]] = record["manifest_sha256"]
                    elif table in {"plan_proposals", "run_syntheses"} and record["artifact_path"]:
                        references.add(record["artifact_path"])
                        expected[record["artifact_path"]] = record["artifact_digest"]
                    page.append(record)
                    page_bytes += len(_json(record))
                    if page_bytes >= 1024 * 1024:
                        put(f"{table}-{number}.json", _json(page))
                        page, page_bytes, number = [], 0, number + 1
                if page:
                    put(f"{table}-{number}.json", _json(page))

            # Content is an allowlist of verified artifacts, immutable handoffs, reports and diffs.
            for row in snapshot.connection.execute(
                "SELECT a.id,a.attempt_id,a.path FROM artifacts a WHERE a.run_id=?", (str(run_id),)
            ):
                references.add(
                    f"runs/{run_id}/attempts/{row['attempt_id']}/workspace/{row['path']}"
                )
            tables = _tables(snapshot)
            if "handoff_snapshots" in tables:
                references.update(
                    r[0]
                    for r in snapshot.connection.execute(
                        "SELECT storage_path FROM handoff_snapshots WHERE run_id=?", (str(run_id),)
                    )
                )
            if transcripts:
                for row in snapshot.connection.execute(
                    "SELECT id FROM sessions WHERE run_id=?", (str(run_id),)
                ):
                    references.update(_transcript_files(state, row[0]))
            removed: list[str] = []
            if "data_cleanup" in tables:
                removed = [
                    json.loads(r[0])["path"]
                    for r in snapshot.connection.execute(
                        "SELECT plan FROM data_cleanup WHERE run_id=?", (str(run_id),)
                    )
                ]
            for reference in sorted(references):
                # Only run-bound content; never treat arbitrary persisted paths as authority.
                if not _content_reference(reference, str(run_id), snapshot):
                    manifest["missing_content"].append(
                        {"reference": reference, "reason": "outside_export_allowlist"}
                    )
                    continue
                try:
                    data = _read(state, reference)
                except (OSError, ValueError):
                    explicit = any(Path(reference).is_relative_to(path) for path in removed)
                    manifest["missing_content"].append(
                        {
                            "reference": reference,
                            "reason": "explicit_cleanup"
                            if explicit
                            else "missing_unsafe_or_changed",
                        }
                    )
                    continue
                if (
                    reference in expected
                    and hashlib.sha256(data).hexdigest() != expected[reference]
                ):
                    manifest["missing_content"].append(
                        {"reference": reference, "reason": "recorded_digest_mismatch"}
                    )
                    continue
                put(f"content-{len(manifest['files'])}", data, reference)
                # Saved reports/bundles refer to these companion diffs by basename.
                if Path(reference).name in {"report.json", "bundle.json"}:
                    for name in ("changes.patch", "bundle.patch", "bundle.json"):
                        sibling = str(Path(reference).with_name(name))
                        if sibling in references:
                            continue
                        try:
                            data = _read(state, sibling)
                        except (OSError, ValueError):
                            continue
                        put(f"content-{len(manifest['files'])}", data, sibling)
        backup.unlink()
        for suffix in ("-journal", "-wal", "-shm"):
            backup.with_name(backup.name + suffix).unlink(missing_ok=True)
        _write(stage / "manifest.json", _json(manifest))
        # COMPLETE is written last into the exact reserved directory.
        _publish(stage, destination, hashlib.sha256(_json(manifest)).hexdigest().encode())
        return manifest


def _transcript_files(state: Path, session_id: str) -> set[str]:
    reference = f"transcripts/{session_id}"
    try:
        with _parent(state, reference) as (parent, name):
            descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
        try:
            names = os.listdir(descriptor)
            if len(names) > MAX_FILES:
                raise ValueError("transcript file inventory exceeds bound")
            return {
                f"{reference}/{name}"
                for name in names
                if name in {"raw.bin", "display.txt", "retention.json"}
                or re.fullmatch(r"(?:raw-[0-9]+\.bin|display-[0-9]+\.txt)", name)
            }
        finally:
            os.close(descriptor)
    except FileNotFoundError:
        return set()


def _content_reference(reference: str, run_id: str, db: Database) -> bool:
    try:
        relative_path(reference, "export reference")
    except ValueError:
        return False
    parts = Path(reference).parts
    if parts[:2] == ("handoffs", run_id):
        return (
            db.connection.execute(
                "SELECT 1 FROM handoff_snapshots WHERE run_id=? AND storage_path=?",
                (run_id, reference),
            ).fetchone()
            is not None
        )
    if len(parts) >= 3 and parts[0] in {"validations", "transcripts"}:
        table = "attempts" if parts[0] == "validations" else "sessions"
        return (
            db.connection.execute(
                f"SELECT 1 FROM {table} WHERE run_id=? AND id=?", (run_id, parts[1])
            ).fetchone()
            is not None
        )
    if parts[:2] == ("runs", run_id):
        # Exclude private dispatch/clarification context and all Git/configuration files.
        if any(p in {".git", ".codex", ".claude", "context"} for p in parts):
            return False
        if parts[2:3] in {("planning",), ("synthesis",)}:
            table = "plan_proposals" if parts[2] == "planning" else "run_syntheses"
            return (
                table in _tables(db)
                and db.connection.execute(
                    f"SELECT 1 FROM {table} WHERE run_id=? AND artifact_path=?",
                    (run_id, reference),
                ).fetchone()
                is not None
            )
        if parts[2:3] == ("validation",):
            return True
        if len(parts) > 5 and parts[2] == "attempts" and parts[4] == "workspace":
            artifact_path = "/".join(parts[5:])
            return (
                db.connection.execute(
                    "SELECT 1 FROM artifacts WHERE run_id=? AND attempt_id=? AND path=?",
                    (run_id, parts[3], artifact_path),
                ).fetchone()
                is not None
            )
    # A bundle can be outside the normal validations layout, but only its exact recorded file.
    if "change_bundles" in _tables(db):
        return (
            db.connection.execute(
                "SELECT 1 FROM change_bundles WHERE run_id=? AND manifest_path=?",
                (run_id, reference),
            ).fetchone()
            is not None
        )
    return False


def _eligible(store: Store, run_id: UUID) -> None:
    if store.runs.get(run_id).state not in TERMINAL:
        raise MaintenanceError("active runs cannot be cleaned")
    db = store.db
    tables = _tables(db)
    for table, condition in (
        ("runs", "state NOT IN ('succeeded','failed','cancelled','interrupted')"),
        ("recovery_records", "hold=1"),
        ("dispatch_reservations", "state!='released' OR cleanup_uncertain=1"),
        ("coordinator_work", "released=0 OR cleanup_uncertain=1"),
        ("planning_operations", "state='intent'"),
    ):
        if (
            table in tables
            and db.connection.execute(f"SELECT 1 FROM {table} WHERE {condition} LIMIT 1").fetchone()
        ):
            raise MaintenanceError("active or unreconciled resources prevent cleanup")
    recovery = Reconciliation(store, "maintenance")
    for row in db.connection.execute("SELECT id FROM attempts WHERE run_id=?", (str(run_id),)):
        if not recovery._confirmed(row[0]):
            # Explicit resolution may establish owned container absence after a crash.
            if "recovery_records" not in tables or not recovery._attempt_clean(row[0]):
                raise MaintenanceError("process cleanup is unverified")


def _resources(store: Store, run_id: UUID) -> list[dict[str, Any]]:
    db, root = store.db, store.db.paths.root
    resources: list[dict[str, Any]] = []
    for row in db.connection.execute("SELECT id FROM sessions WHERE run_id=?", (str(run_id),)):
        resources.append(
            {"id": f"transcript:{row[0]}", "path": f"transcripts/{row[0]}", "kind": "tree"}
        )
    for row in db.connection.execute(
        "SELECT id,attempt_id,path FROM artifacts WHERE run_id=?", (str(run_id),)
    ):
        resources.append(
            {
                "id": f"artifact:{row[0]}",
                "path": f"runs/{run_id}/attempts/{row[1]}/workspace/{row[2]}",
                "kind": "file",
            }
        )
    for row in db.connection.execute(
        "SELECT id,attempt_id,path,payload FROM workspaces WHERE run_id=?", (str(run_id),)
    ):
        expected = root / f"runs/{run_id}/attempts/{row[1]}/workspace"
        if Path(row[2]) != expected:
            raise ValueError("workspace escapes its exact owned scope")
        resources.append(
            {
                "id": f"workspace:{row[0]}",
                "path": str(expected.relative_to(root)),
                "kind": "workspace",
                "run_owned_ref": json.loads(row[3])["record"]["branch"],
            }
        )
    if "integrations" in _tables(db):
        row = db.connection.execute(
            "SELECT workspace_path,branch FROM integrations WHERE run_id=?", (str(run_id),)
        ).fetchone()
        if row:
            expected = root / f"runs/{run_id}/integration/workspace"
            if Path(row[0]) != expected:
                raise ValueError("integration escapes its exact owned scope")
            resources.append(
                {
                    "id": f"integration:{run_id}",
                    "path": str(expected.relative_to(root)),
                    "kind": "integration",
                    "run_owned_ref": "refs/heads/" + row[1],
                }
            )
    if "handoff_snapshots" in _tables(db):
        for row in db.connection.execute(
            "SELECT id,storage_path FROM handoff_snapshots WHERE run_id=?", (str(run_id),)
        ):
            if row[1] != f"handoffs/{run_id}/{row[0]}":
                raise ValueError("handoff binding differs")
            used = bool(
                db.connection.execute(
                    "SELECT 1 FROM handoff_deliveries WHERE snapshot_id=? LIMIT 1", (row[0],)
                ).fetchone()
            )
            resources.append(
                {"id": f"handoff:{row[0]}", "path": row[1], "kind": "file", "referenced": used}
            )
    for table, prefix in (("plan_proposals", "proposal"), ("run_syntheses", "synthesis")):
        if table not in _tables(db):
            continue
        for row in db.connection.execute(
            f"SELECT artifact_path FROM {table} WHERE run_id=? AND artifact_path IS NOT NULL",
            (str(run_id),),
        ):
            if not _content_reference(row[0], str(run_id), db):
                raise ValueError("role evidence escapes its exact owned scope")
            resources.append(
                {
                    "id": f"{prefix}:{run_id}",
                    "path": row[0],
                    "kind": "file",
                    "referenced": True,
                }
            )
    return resources


def cleanup_preview(state: Path, run_id: UUID) -> dict[str, Any]:
    """No lock file, database initialization, migration, engine call or Git mutation."""
    with maintenance_lock(state, exclusive=False), Database(state, read_only=True) as db:
        store = Store(db)
        resources = _resources(store, run_id)
        deleted = {row["resource_id"]: row for row in deletion_history(store, run_id)}
        try:
            _eligible(store, run_id)
            blocked = None
        except ValueError:
            blocked = "active_unreconciled_or_cleanup_uncertain"
        for resource in resources:
            resource["deletion"] = deleted.get(resource["id"])
            resource["present"] = (db.paths.root / resource["path"]).exists()
            if resource["kind"] in {"workspace", "integration"}:
                resource["artifacts_require_explicit_selection"] = [
                    r["id"]
                    for r in resources
                    if r["id"].startswith("artifact:")
                    and r["path"].startswith(resource["path"] + "/")
                ]
        return {
            "schema_version": 1,
            "run_id": str(run_id),
            "blocked": blocked,
            "resources": resources,
            "requires_supervisor_stopped": True,
        }


def _plan(
    store: Store, resource: dict[str, Any], selected: set[str], resources: list[dict[str, Any]]
) -> dict[str, Any]:
    resource = dict(resource)
    root = store.db.paths.root
    if resource.get("referenced"):
        raise MaintenanceError("referenced evidence cannot be removed")
    try:
        resource["identity"] = _identity(root, resource["path"])
    except FileNotFoundError:
        raise MaintenanceError("selected resource is already absent") from None
    if resource["kind"] in {"workspace", "integration"}:
        for artifact in resources:
            if artifact["id"].startswith("artifact:") and artifact["path"].startswith(
                resource["path"] + "/"
            ):
                if (
                    artifact["id"] not in selected
                    and not store.db.connection.execute(
                        "SELECT 1 FROM data_cleanup WHERE run_id=? AND resource_id=? "
                        "AND state='deleted'",
                        (resource["path"].split("/")[1], artifact["id"]),
                    ).fetchone()
                ):
                    raise MaintenanceError(
                        "workspace deletion requires explicit artifact selection"
                    )
        if resource["kind"] == "workspace":
            inspect_workspace(store, resource["id"].split(":")[1])
        else:
            inspect_integration(store, resource["id"].split(":")[1])
        workspace = root / resource["path"]
        resource["branch"] = git(workspace, "symbolic-ref", "HEAD").decode().strip()
        resource["head"] = git(workspace, "rev-parse", "--verify", "HEAD").decode().strip()
        common = Path(
            git(workspace, "rev-parse", "--path-format=absolute", "--git-common-dir")
            .decode()
            .strip()
        )
        resource["common"] = str(common)
        resource["common_identity"] = [common.lstat().st_dev, common.lstat().st_ino]
        resource["linked"] = common != workspace / ".git"
        if resource["linked"]:
            require_private(workspace, directory=True)
            # Source Git ownership/binding was verified by inspect_workspace.
            resource["source"] = str(common.parent)
            metadata = Path(git(workspace, "rev-parse", "--absolute-git-dir").decode().strip())
            if metadata.parent != common / "worktrees":
                raise ValueError("worktree metadata escapes source Git ownership")
            resource["git_directory"] = str(metadata.relative_to(common))
            resource["git_directory_identity"] = _identity(common, resource["git_directory"])
    elif resource["kind"] == "file":
        resource["sha256"] = hashlib.sha256(_read(root, resource["path"])).hexdigest()
    return resource


def _remove_tree(parent: int, name: str) -> None:
    """Descriptor-relative deletion never follows a swapped parent or child symlink."""
    descriptor = os.open(name, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW, dir_fd=parent)
    try:
        for child in os.listdir(descriptor):
            info = os.stat(child, dir_fd=descriptor, follow_symlinks=False)
            if stat.S_ISDIR(info.st_mode):
                _remove_tree(descriptor, child)
            else:
                os.unlink(child, dir_fd=descriptor)
    finally:
        os.close(descriptor)
    os.rmdir(name, dir_fd=parent)


def _delete(store: Store, plan: dict[str, Any]) -> None:
    root = store.db.paths.root
    reference, kind = plan["path"], plan["kind"]
    try:
        current = _identity(root, reference)
    except FileNotFoundError:
        current = None
    if current is not None and current != plan["identity"]:
        raise MaintenanceError("resource identity changed after intent")
    if kind in {"workspace", "integration"}:
        workspace = root / reference
        if plan["linked"]:
            common = Path(plan["common"])
            # Persisted paths are evidence, never sufficient deletion authority on their own.
            info = common.lstat()
            if stat.S_ISLNK(info.st_mode) or [info.st_dev, info.st_ino] != plan["common_identity"]:
                raise ValueError("source Git identity changed")
            source = Path(plan["source"])
            refs = (
                git(source, "for-each-ref", "--format=%(refname) %(objectname)", plan["branch"])
                .decode()
                .splitlines()
            )
            if refs and refs != [plan["branch"] + " " + plan["head"]]:
                raise ValueError("run ref changed")
            registry = git(source, "worktree", "list", "--porcelain", "-z")
            entries = [
                entry.split(b"\0")
                for entry in registry.split(b"\0\0")
                if b"worktree " + os.fsencode(workspace) in entry.split(b"\0")
            ]
            if len(entries) > 1 or (current is not None and not entries):
                raise MaintenanceError("worktree registration differs from cleanup intent")
            if entries:
                if not refs or any(
                    field not in entries[0]
                    for field in (
                        b"HEAD " + plan["head"].encode(),
                        b"branch " + plan["branch"].encode(),
                    )
                ):
                    raise MaintenanceError("worktree registration changed after intent")
                metadata = plan.get("git_directory")
                if metadata is not None:
                    if _identity(common, metadata) != plan["git_directory_identity"]:
                        raise MaintenanceError("worktree metadata identity changed after intent")
                    if (
                        _read(common, metadata + "/gitdir", 4096)
                        != os.fsencode(workspace / ".git") + b"\n"
                    ):
                        raise MaintenanceError("worktree metadata binding changed after intent")
                # Git refuses removal after a crash deletes the .git link. Restore
                # only that link, using independently reverified registry/metadata
                # and an exclusive descriptor-relative write into the same inode.
                if (
                    current is not None
                    and not (workspace / ".git").exists()
                    and metadata is not None
                ):
                    with _parent(root, reference + "/.git") as (parent, name):
                        info = os.fstat(parent)
                        if [info.st_dev, info.st_ino] != plan["identity"]:
                            raise MaintenanceError("workspace changed before cleanup retry")
                        temporary = f".cleanup-git-{uuid4()}"
                        descriptor = os.open(
                            temporary,
                            os.O_WRONLY | os.O_CREAT | os.O_EXCL | os.O_NOFOLLOW,
                            0o600,
                            dir_fd=parent,
                        )
                        try:
                            with os.fdopen(descriptor, "wb") as stream:
                                stream.write(b"gitdir: " + os.fsencode(common / metadata) + b"\n")
                                stream.flush()
                                os.fsync(stream.fileno())
                            # Publish a complete link without replacing a concurrent file.
                            # An orphan temporary file remains within the selected tree.
                            os.link(
                                temporary,
                                name,
                                src_dir_fd=parent,
                                dst_dir_fd=parent,
                                follow_symlinks=False,
                            )
                            os.fsync(parent)
                        finally:
                            os.unlink(temporary, dir_fd=parent)
                if current is not None:
                    inspect_workspace(store, plan["id"].split(":")[1])
                    if git(workspace, "rev-parse", "HEAD").decode().strip() != plan["head"]:
                        raise ValueError("workspace ref changed")
                if (workspace / ".git").is_symlink():
                    raise MaintenanceError("worktree metadata was redirected")
                git(source, "worktree", "remove", "--force", "--", str(workspace))
            registry = git(source, "worktree", "list", "--porcelain", "-z")
            if any(
                b"worktree " + os.fsencode(workspace) in entry.split(b"\0")
                for entry in registry.split(b"\0\0")
            ):
                raise MaintenanceError("worktree registration remains; manual inspection required")
            refs = (
                git(source, "for-each-ref", "--format=%(refname) %(objectname)", plan["branch"])
                .decode()
                .splitlines()
            )
            if refs:
                if refs != [plan["branch"] + " " + plan["head"]]:
                    raise ValueError("run ref changed")
                git(source, "update-ref", "-d", plan["branch"], plan["head"])
            return
        if current is not None:
            # An intent authorizes restart after partial deletion; Git metadata may be gone.
            # Inode binding confines recursive removal to the selected owned directory.
            with _parent(root, reference) as (parent, name):
                info = os.stat(name, dir_fd=parent, follow_symlinks=False)
                if [info.st_dev, info.st_ino] != plan["identity"]:
                    raise ValueError("workspace changed before deletion")
                _remove_tree(parent, name)
                os.fsync(parent)
        return
    if current is None:
        return
    if kind == "file" and hashlib.sha256(_read(root, reference)).hexdigest() != plan["sha256"]:
        raise ValueError("file changed before deletion")
    with _parent(root, reference) as (parent, name):
        info = os.stat(name, dir_fd=parent, follow_symlinks=False)
        if [info.st_dev, info.st_ino] != plan["identity"]:
            raise ValueError("resource changed before deletion")
        if kind == "tree":
            _remove_tree(parent, name)
        else:
            os.unlink(name, dir_fd=parent)
        os.fsync(parent)


def cleanup_execute(state: Path, run_id: UUID, resource_ids: list[str]) -> dict[str, Any]:
    if not resource_ids or len(resource_ids) > 512 or len(set(resource_ids)) != len(resource_ids):
        raise MaintenanceError("select distinct exact resource IDs")
    # Supervisor ownership serializes against admission/recovery. Directory lock excludes exports.
    ownership = Ownership(state)
    with maintenance_lock(state, exclusive=True):
        try:
            ownership.__enter__()
        except AlreadyRunning:
            raise MaintenanceError("stop the supervisor before cleanup") from None
        try:
            return _cleanup(state, run_id, resource_ids)
        finally:
            ownership.__exit__(None, None, None)


def _cleanup(state: Path, run_id: UUID, resource_ids: list[str]) -> dict[str, Any]:
    with Database(state) as db:
        store = Store(db)
        _eligible(store, run_id)
        resources = _resources(store, run_id)
        available = {r["id"]: r for r in resources}
        selected = set(resource_ids)
        if not selected <= available.keys():
            raise MaintenanceError("unknown or foreign resource ID")
        plans = {}
        # Validate every selection before committing any intent or deleting anything.
        for resource_id in resource_ids:
            saved = db.connection.execute(
                "SELECT plan FROM data_cleanup WHERE run_id=? AND resource_id=?",
                (str(run_id), resource_id),
            ).fetchone()
            plans[resource_id] = (
                json.loads(saved[0])
                if saved
                else _plan(store, available[resource_id], selected, resources)
            )
        for resource_id, plan in plans.items():
            if plan["id"] != resource_id or plan["path"] != available[resource_id]["path"]:
                raise ValueError("saved cleanup scope differs")
        with db.transaction():
            for resource_id, plan in plans.items():
                db.connection.execute(
                    "INSERT OR IGNORE INTO data_cleanup(run_id,resource_id,state,plan) "
                    "VALUES (?,?,'intent',?)",
                    (str(run_id), resource_id, json.dumps(plan)),
                )
        # Files before enclosing workspaces, so artifact selections remain independently audited.
        for resource_id, plan in sorted(plans.items(), key=lambda pair: pair[1]["kind"] != "file"):
            row = db.connection.execute(
                "SELECT state FROM data_cleanup WHERE run_id=? AND resource_id=?",
                (str(run_id), resource_id),
            ).fetchone()
            if row[0] == "deleted":
                continue
            _delete(store, plan)
            with db.transaction():
                db.connection.execute(
                    "UPDATE data_cleanup SET state='deleted',"
                    "completed_at=strftime('%Y-%m-%dT%H:%M:%fZ','now') "
                    "WHERE run_id=? AND resource_id=?",
                    (str(run_id), resource_id),
                )
        return {
            "schema_version": 1,
            "run_id": str(run_id),
            "deletions": deletion_history(store, run_id),
        }


def inspect_export(destination: Path) -> dict[str, Any]:
    """Verify every digest before exposing saved history; never import or execute it."""
    require_private(destination, directory=True)
    raw = _read(destination, "manifest.json", 8 * 1024 * 1024)
    if _read(destination, "COMPLETE", 64) != hashlib.sha256(raw).hexdigest().encode():
        raise MaintenanceError("export completion digest differs")
    manifest = json.loads(raw)
    if manifest.get("schema_version") != 1 or len(manifest["files"]) > MAX_FILES:
        raise ValueError("unsupported export manifest")
    total, names = 0, set()
    for entry in manifest["files"]:
        name = entry["path"]
        if name in names or "/" in name or name in {"manifest.json", "COMPLETE"}:
            raise ValueError("invalid export file entry")
        names.add(name)
        data = _read(destination, name)
        total += len(data)
        if (
            total > MAX_EXPORT
            or len(data) != entry["size"]
            or hashlib.sha256(data).hexdigest() != entry["sha256"]
        ):
            raise MaintenanceError("export content digest differs")
    return {"manifest": manifest, "history": json.loads(_read(destination, "history.json"))}
