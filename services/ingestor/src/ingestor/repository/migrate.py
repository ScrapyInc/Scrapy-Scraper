import argparse
import hashlib
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path
from typing import Literal, NoReturn

import psycopg

from ..environment import EnvironmentFileError, load_environment
from ..logging import create_logger
from ..logging.types import Logger
from .connection import (
    ConnectionOptions,
    DatabaseConnectionError,
    connect_with_options,
    connection_failure_diagnostic,
    connection_options,
    require_str,
)

_MIGRATION_NAME = re.compile(r"^(\d{3,})_[a-z0-9_]+\.sql$")

type _LedgerName = Literal["public.schema_migrations", "supermarket.schema_migrations"]


class MigrationError(Exception):
    pass


_CLI_ERRORS = (
    MigrationError,
    EnvironmentFileError,
    DatabaseConnectionError,
    psycopg.Error,
    OSError,
    RuntimeError,
    ValueError,
)


@dataclass(frozen=True)
class Migration:
    version: str
    name: str
    forward: str = field(repr=False)
    rollback: str = field(repr=False)
    checksum: str
    rollback_checksum: str


def _read_sql(path: Path, root: Path) -> str:
    if not path.resolve().is_relative_to(root) or path.is_symlink():
        raise MigrationError("MIGRATION_OUTSIDE_PROJECT")
    return path.read_text(encoding="utf-8-sig").replace("\r\n", "\n")


def load_migrations(project_root: Path) -> tuple[Migration, ...]:
    root = project_root.resolve()
    directory = root / "db/migrations"
    if any(
        not folder.resolve().is_relative_to(root) for folder in (directory, root / "db/rollback")
    ):
        raise MigrationError("MIGRATION_OUTSIDE_PROJECT")
    paths = list(directory.glob("*.sql"))
    if not paths:
        raise MigrationError("MISSING_MIGRATIONS")
    versions: set[int] = set()
    migrations: list[Migration] = []
    for path in paths:
        match = _MIGRATION_NAME.fullmatch(path.name)
        if match is None:
            raise MigrationError("INVALID_MIGRATION_NAME")
        version = match.group(1)
        if int(version) in versions:
            raise MigrationError("DUPLICATE_VERSION")
        versions.add(int(version))
        rollback_path = root / "db/rollback" / path.name
        if not rollback_path.is_file():
            raise MigrationError("MISSING_ROLLBACK")
        forward = _read_sql(path, root)
        rollback = _read_sql(rollback_path, root)
        migrations.append(
            Migration(
                version,
                path.name,
                forward,
                rollback,
                hashlib.sha256(forward.encode()).hexdigest(),
                hashlib.sha256(rollback.encode()).hexdigest(),
            )
        )
    return tuple(sorted(migrations, key=lambda migration: int(migration.version)))


def _lock(connection: psycopg.Connection) -> None:
    connection.execute("SET LOCAL lock_timeout = '5s'")
    connection.execute("SET LOCAL statement_timeout = '120s'")
    connection.execute("SELECT pg_advisory_xact_lock(1397900112, 1)")


def _ledger(connection: psycopg.Connection) -> _LedgerName | None:
    row = connection.execute(
        "SELECT to_regclass('public.schema_migrations'), "
        "to_regclass('supermarket.schema_migrations')"
    ).fetchone()
    if row is None:
        return None
    public, legacy = row[0], row[1]
    if public and legacy:
        raise MigrationError("MIGRATION_HISTORY_DIVERGED")
    if public:
        return "public.schema_migrations"
    if legacy:
        return "supermarket.schema_migrations"
    return None


def _select_ledger_rows(
    connection: psycopg.Connection, ledger: _LedgerName
) -> list[tuple[str, str, str, str]]:
    if ledger == "public.schema_migrations":
        raw_rows = connection.execute(
            "SELECT version,name,checksum,rollback_checksum FROM public.schema_migrations"
        ).fetchall()
    else:
        raw_rows = connection.execute(
            "SELECT version,name,checksum,rollback_checksum FROM supermarket.schema_migrations"
        ).fetchall()
    return [
        (
            require_str(row[0]),
            require_str(row[1]),
            require_str(row[2]),
            require_str(row[3]),
        )
        for row in raw_rows
    ]


def _insert_ledger_row(
    connection: psycopg.Connection, ledger: _LedgerName, migration: Migration
) -> None:
    params = (
        migration.version,
        migration.name,
        migration.checksum,
        migration.rollback_checksum,
    )
    if ledger == "public.schema_migrations":
        connection.execute(
            "INSERT INTO public.schema_migrations("
            "version,name,checksum,rollback_checksum) VALUES (%s,%s,%s,%s)",
            params,
        )
    else:
        connection.execute(
            "INSERT INTO supermarket.schema_migrations("
            "version,name,checksum,rollback_checksum) VALUES (%s,%s,%s,%s)",
            params,
        )


def _delete_ledger_row(connection: psycopg.Connection, ledger: _LedgerName, version: str) -> None:
    if ledger == "public.schema_migrations":
        connection.execute("DELETE FROM public.schema_migrations WHERE version=%s", (version,))
    else:
        connection.execute("DELETE FROM supermarket.schema_migrations WHERE version=%s", (version,))


def _history(connection: psycopg.Connection, migrations: tuple[Migration, ...]) -> tuple[str, ...]:
    ledger = _ledger(connection)
    if ledger is None:
        return ()
    rows = _select_ledger_rows(connection, ledger)
    expected = {migration.version: migration for migration in migrations}
    if any(row[0] not in expected for row in rows):
        raise MigrationError("MIGRATION_HISTORY_DIVERGED")
    rows.sort(key=lambda row: int(row[0]))
    for version, name, checksum, rollback_checksum in rows:
        migration = expected[version]
        if (name, checksum, rollback_checksum) != (
            migration.name,
            migration.checksum,
            migration.rollback_checksum,
        ):
            raise MigrationError("MIGRATION_DRIFT")
    versions = tuple(row[0] for row in rows)
    if versions != tuple(migration.version for migration in migrations[: len(versions)]):
        raise MigrationError("MIGRATION_HISTORY_DIVERGED")
    return versions


def _check_connection(connection: psycopg.Connection) -> None:
    if not connection.autocommit:
        raise MigrationError("AUTOCOMMIT_CONNECTION_REQUIRED")


def migration_status(
    connection: psycopg.Connection, migrations: tuple[Migration, ...]
) -> tuple[str, ...]:
    _check_connection(connection)
    with connection.transaction():
        _lock(connection)
        return _history(connection, migrations)


def apply_migrations(
    connection: psycopg.Connection, migrations: tuple[Migration, ...]
) -> tuple[str, ...]:
    _check_connection(connection)
    with connection.transaction():
        _lock(connection)
        if _ledger(connection) is None:
            connection.execute("""CREATE SCHEMA IF NOT EXISTS supermarket;
            REVOKE ALL ON SCHEMA supermarket FROM PUBLIC;
            CREATE TABLE IF NOT EXISTS supermarket.schema_migrations(
                version text PRIMARY KEY, name text NOT NULL, checksum text NOT NULL,
                rollback_checksum text NOT NULL, applied_at timestamptz NOT NULL DEFAULT now()
            ); REVOKE ALL ON supermarket.schema_migrations FROM PUBLIC;""")
        applied = _history(connection, migrations)
        pending = migrations[len(applied) :]
        for migration in pending:
            connection.execute(migration.forward.encode("utf-8"), prepare=False)
            ledger = _ledger(connection)
            if ledger is None:
                raise MigrationError("MIGRATION_HISTORY_DIVERGED")
            _insert_ledger_row(connection, ledger, migration)
        return tuple(migration.version for migration in pending)


def rollback_migration(
    connection: psycopg.Connection,
    migrations: tuple[Migration, ...],
    *,
    version: str,
) -> None:
    _check_connection(connection)
    with connection.transaction():
        _lock(connection)
        applied = _history(connection, migrations)
        if not applied or version != applied[-1]:
            raise MigrationError("ROLLBACK_MUST_TARGET_LATEST")
        migration = next(migration for migration in migrations if migration.version == version)
        connection.execute(migration.rollback.encode("utf-8"), prepare=False)
        ledger = _ledger(connection)
        if ledger is None:
            raise MigrationError("MIGRATION_HISTORY_DIVERGED")
        _delete_ledger_row(connection, ledger, version)


def _connection_options(url: str, env: Mapping[str, str], root: Path) -> ConnectionOptions:
    try:
        return connection_options(url, env, root)
    except DatabaseConnectionError as error:
        raise MigrationError(str(error)) from None


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        super().error("Invalid migration command; use --help")


def _execute_cli_operation(
    operation: str, version: str | None, env: Mapping[str, str]
) -> tuple[str, ...]:
    url = env.get("MIGRATION_DATABASE_URL") or env.get("DATABASE_URL")
    if not url:
        raise MigrationError("DATABASE_URL_REQUIRED")
    if operation == "rollback":
        if not version or not re.fullmatch(r"\d{3,}", version):
            raise MigrationError("ROLLBACK_VERSION_REQUIRED")
    elif version:
        raise MigrationError("VERSION_ONLY_VALID_FOR_ROLLBACK")
    root = Path.cwd().resolve()
    options = _connection_options(url, env, root)
    migrations = load_migrations(root)
    with connect_with_options(url, options) as connection:
        if operation == "apply":
            return apply_migrations(connection, migrations)
        if operation == "rollback":
            if version is None:
                raise MigrationError("ROLLBACK_VERSION_REQUIRED")
            rollback_migration(connection, migrations, version=version)
            return (version,)
        return migration_status(connection, migrations)


def _log_migration_failure(logger: Logger, error: Exception) -> None:
    code, message = connection_failure_diagnostic(error)
    code = str(error) if isinstance(error, (MigrationError, EnvironmentFileError)) else code
    if code == "DATABASE_CA_FILE_INVALID":
        message = "Set DATABASE_SSLROOTCERT to an existing CA certificate file inside the project."
    if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", code):
        code = "MIGRATION_FAILED"
    logger.error("migration.failed", message, error_code=code, error=error)


def main(argv: Sequence[str] | None = None, *, env: Mapping[str, str] | None = None) -> int:
    parser = _Parser(
        description="Explicit database administration; rollback removes application data"
    )
    parser.add_argument("operation", choices=("status", "apply", "rollback"))
    parser.add_argument("--version", help="Required latest version for destructive rollback")
    args = parser.parse_args(argv)
    operation = require_str(args.operation)
    version = args.version if isinstance(args.version, str) else None
    logger = create_logger()
    try:
        loaded_env = load_environment(env)
        logger = create_logger(
            environment=loaded_env.get("LOG_ENV", "administration"),
            version=loaded_env.get("APP_VERSION") or loaded_env.get("GITHUB_SHA") or "unknown",
        )
        versions = _execute_cli_operation(operation, version, loaded_env)
    except _CLI_ERRORS as error:
        _log_migration_failure(logger, error)
        return 2
    else:
        logger.info(
            "migration.completed",
            "Database administration completed",
            operation=operation,
            versions=versions,
        )
        return 0
    finally:
        logger.flush()


if __name__ == "__main__":
    raise SystemExit(main())
