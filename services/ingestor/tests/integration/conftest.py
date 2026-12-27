"""Real database tests require an explicitly designated disposable test database."""

import os
from collections.abc import Iterator
from pathlib import Path
from uuid import uuid4

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

from ingestor.repository.migrate import load_migrations

ROOT = Path(__file__).resolve().parents[4]


@pytest.fixture
def db_url() -> str:
    value = os.environ.get("TEST_DATABASE_URL")
    if not value:
        pytest.fail(
            "TEST_DATABASE_URL is required for integration tests; use a disposable database"
        )
    return value


@pytest.fixture
def unmigrated_db(db_url: str) -> Iterator[psycopg.Connection]:
    with psycopg.connect(db_url, connect_timeout=5) as connection:
        if not connection.info.dbname.startswith("ingestor_test"):
            pytest.fail("Integration database name must start with ingestor_test")
        try:
            yield connection
        finally:
            connection.rollback()


@pytest.fixture
def db(unmigrated_db: psycopg.Connection) -> psycopg.Connection:
    for migration in load_migrations(ROOT):
        unmigrated_db.execute(migration.forward.encode("utf-8"), prepare=False)
    return unmigrated_db


@pytest.fixture
def migration_db(db_url: str) -> Iterator[psycopg.Connection]:
    parameters = conninfo_to_dict(db_url)
    dbname = parameters.get("dbname")
    if not isinstance(dbname, str) or not dbname.startswith("ingestor_test"):
        pytest.fail("Migration tests require a disposable ingestor_test database")
    database_name = "ingestor_test_" + uuid4().hex
    admin_dsn = make_conninfo(db_url, connect_timeout=5)
    with psycopg.connect(admin_dsn, autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE DATABASE {}").format(sql.Identifier(database_name)))
        try:
            target_dsn = make_conninfo(db_url, connect_timeout=5, dbname=database_name)
            with psycopg.connect(target_dsn, autocommit=True) as connection:
                yield connection
        finally:
            # Only remove the uniquely named database this fixture created.
            admin.execute(
                sql.SQL("DROP DATABASE {} WITH (FORCE)").format(sql.Identifier(database_name))
            )
