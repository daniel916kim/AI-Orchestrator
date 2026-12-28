"""SQLite initialization, version checks, and composable transactions."""

import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from importlib.resources import files
from pathlib import Path
from types import TracebackType

from .paths import DataPaths, private_directory, require_private

SCHEMA_VERSION = 15


class UnsupportedSchema(ValueError):
    """The database cannot be safely opened by this implementation."""


def _initial_migration() -> str:
    return (
        files("ai_orchestrator.storage").joinpath("migrations/001_initial.sql").read_text("utf-8")
    )


def _check_version(connection: sqlite3.Connection) -> int:
    version = int(connection.execute("PRAGMA user_version").fetchone()[0])
    if version < 0 or version > SCHEMA_VERSION:
        raise UnsupportedSchema(
            "database schema is newer than or incompatible with this application"
        )
    if version == 0:
        if connection.execute(
            "SELECT 1 FROM sqlite_master WHERE name NOT LIKE 'sqlite_%'"
        ).fetchone():
            raise UnsupportedSchema("unversioned database already contains application objects")
    else:
        try:
            recorded = connection.execute("SELECT max(version) FROM schema_migrations").fetchone()[
                0
            ]
        except sqlite3.DatabaseError as error:
            raise UnsupportedSchema("migration history is missing") from error
        if recorded != version:
            raise UnsupportedSchema("migration history and schema version disagree")
    return version


class Database:
    def __init__(self, state_dir: Path, *, read_only: bool = False) -> None:
        self.state_dir = state_dir.absolute()
        if read_only:
            require_private(self.state_dir, directory=True)
            self.paths = DataPaths(self.state_dir)
            self.path = self.state_dir / "state.sqlite3"
            require_private(self.path, directory=False)
            self.connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
            self.connection.row_factory = sqlite3.Row
            self._savepoint = 0
            try:
                if _check_version(self.connection) == 0:
                    raise UnsupportedSchema("history database has not been initialized")
                self.connection.execute("PRAGMA query_only=ON")
            except BaseException:
                self.connection.close()
                raise
            return
        private_directory(self.state_dir)
        self.paths = DataPaths(self.state_dir)
        self.path = self.state_dir / "state.sqlite3"
        try:
            descriptor = os.open(self.path, os.O_CREAT | os.O_EXCL | os.O_WRONLY, 0o600)
        except FileExistsError:
            pass
        else:
            os.close(descriptor)
        require_private(self.path, directory=False)
        # Reject a future schema before opening a writable connection or
        # issuing journal settings/migrations. Do not chmod existing data.
        probe_connection = sqlite3.connect(self.path.as_uri() + "?mode=ro", uri=True)
        try:
            _check_version(probe_connection)
        finally:
            probe_connection.close()
        self.connection = sqlite3.connect(self.path, isolation_level=None, timeout=5)
        self.connection.row_factory = sqlite3.Row
        self._savepoint = 0
        try:
            self.connection.execute("PRAGMA foreign_keys=ON")
            if self.connection.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
                raise RuntimeError("SQLite foreign keys could not be enabled")
            # SQLite parent-table rebuilds require foreign keys disabled before
            # BEGIN. Check all references under the migration write lock before
            # committing, then restore enforcement before exposing the connection.
            migrating = _check_version(self.connection) < SCHEMA_VERSION
            if migrating:
                self.connection.execute("PRAGMA foreign_keys=OFF")
            # Serializes competing initializers and rechecks under the write lock.
            with self.transaction():
                current = _check_version(self.connection)
                for version in range(current + 1, SCHEMA_VERSION + 1):
                    migration = (
                        _initial_migration()
                        if version == 1
                        else files("ai_orchestrator.storage")
                        .joinpath(
                            "migrations/002_supervisor.sql"
                            if version == 2
                            else "migrations/003_graph_admission.sql"
                            if version == 3
                            else "migrations/004_dispatch_policy.sql"
                            if version == 4
                            else "migrations/005_handoffs.sql"
                            if version == 5
                            else "migrations/006_integration.sql"
                            if version == 6
                            else "migrations/007_run_validation.sql"
                            if version == 7
                            else "migrations/008_client_selection.sql"
                            if version == 8
                            else "migrations/009_inspection.sql"
                            if version == 9
                            else "migrations/010_recovery.sql"
                            if version == 10
                            else "migrations/011_cleanup_evidence.sql"
                            if version == 11
                            else "migrations/012_startup_retry.sql"
                            if version == 12
                            else "migrations/013_data_cleanup.sql"
                            if version == 13
                            else "migrations/014_planning.sql"
                            if version == 14
                            else "migrations/015_synthesis.sql"
                        )
                        .read_text("utf-8")
                    )
                    statement = ""
                    for line in migration.splitlines(keepends=True):
                        statement += line
                        if sqlite3.complete_statement(statement):
                            self.connection.execute(statement)
                            statement = ""
                    if statement.strip():
                        raise ValueError("migration contains an incomplete statement")
                    self.connection.execute(
                        "INSERT INTO schema_migrations(version, applied_at) "
                        "VALUES (?, strftime('%Y-%m-%dT%H:%M:%fZ','now'))",
                        (version,),
                    )
                    self.connection.execute(f"PRAGMA user_version={version}")
                if (
                    migrating
                    and self.connection.execute("PRAGMA foreign_key_check").fetchone() is not None
                ):
                    raise sqlite3.IntegrityError("migration violates foreign key constraints")
            self.connection.execute("PRAGMA foreign_keys=ON")
            if self.connection.execute("PRAGMA foreign_keys").fetchone()[0] != 1:
                raise RuntimeError("SQLite foreign keys could not be restored")
        except BaseException:
            self.connection.close()
            raise

    @contextmanager
    def transaction(self) -> Iterator[sqlite3.Connection]:
        nested = self.connection.in_transaction
        self._savepoint += 1
        name = f"unit_{self._savepoint}"
        self.connection.execute(f"SAVEPOINT {name}" if nested else "BEGIN IMMEDIATE")
        try:
            yield self.connection
            self.connection.execute(f"RELEASE SAVEPOINT {name}" if nested else "COMMIT")
        except BaseException:
            if self.connection.in_transaction:
                if nested:
                    self.connection.execute(f"ROLLBACK TO SAVEPOINT {name}")
                    self.connection.execute(f"RELEASE SAVEPOINT {name}")
                else:
                    self.connection.execute("ROLLBACK")
            raise

    def close(self) -> None:
        self.connection.close()

    def __enter__(self) -> "Database":
        return self

    def __exit__(
        self,
        kind: type[BaseException] | None,
        value: BaseException | None,
        traceback: TracebackType | None,
    ) -> None:
        self.close()
