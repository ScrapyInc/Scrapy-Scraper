from collections.abc import Callable, Mapping
from datetime import datetime
from pathlib import Path
from typing import TypedDict, TypeGuard
from urllib.parse import SplitResult, parse_qsl, urlsplit
from uuid import UUID

import psycopg

_FORBIDDEN_QUERY_KEYS = (
    "service",
    "host",
    "hostaddr",
    "port",
    "user",
    "password",
    "dbname",
    "passfile",
    "sslcert",
    "sslkey",
    "sslrootcert",
    "sslcrl",
    "sslcrldir",
)


class ConnectionOptions(TypedDict, total=False):
    autocommit: bool
    connect_timeout: int
    sslmode: str
    passfile: str
    sslrootcert: str
    options: str
    keepalives: int
    keepalives_idle: int
    keepalives_interval: int
    keepalives_count: int
    tcp_user_timeout: int


class DatabaseConnectionError(Exception):
    pass


def _parse_url(url: str) -> tuple[SplitResult, bool]:
    try:
        parsed = urlsplit(url)
        _ = parsed.port
    except ValueError:
        raise DatabaseConnectionError("INVALID_DATABASE_URL") from None
    if (
        parsed.scheme not in ("postgres", "postgresql")
        or not parsed.hostname
        or not parsed.username
        or not parsed.path.strip("/")
        or parsed.fragment
    ):
        raise DatabaseConnectionError("INVALID_DATABASE_URL")
    query = dict(parse_qsl(parsed.query))
    if any(key in query for key in _FORBIDDEN_QUERY_KEYS):
        raise DatabaseConnectionError("INVALID_DATABASE_URL")
    local_test = parsed.hostname in ("127.0.0.1", "localhost", "::1") and parsed.path.lstrip(
        "/"
    ).startswith("ingestor_test")
    if not local_test and not parsed.password:
        raise DatabaseConnectionError("INVALID_DATABASE_URL")
    return parsed, local_test


def _resolve_ca_certificate(certificate: str, root: Path) -> str:
    try:
        resolved_root = root.resolve()
        path = (resolved_root / certificate).resolve()
        is_valid = path.is_relative_to(resolved_root) and path.is_file()
    except OSError:
        raise DatabaseConnectionError("DATABASE_CA_FILE_INVALID") from None
    if not is_valid:
        raise DatabaseConnectionError("DATABASE_CA_FILE_INVALID")
    return str(path)


def connection_options(url: str, env: Mapping[str, str], root: Path) -> ConnectionOptions:
    _, local_test = _parse_url(url)
    if env.get("PGSERVICE"):
        raise DatabaseConnectionError("PGSERVICE_NOT_SUPPORTED")
    options: ConnectionOptions = {
        "autocommit": True,
        "connect_timeout": 10,
        "sslmode": "disable" if local_test else "verify-full",
        "passfile": str(root / "Temp/disabled-passfile"),
    }
    if not local_test:
        options["sslrootcert"] = "system"
        if certificate := env.get("DATABASE_SSLROOTCERT"):
            options["sslrootcert"] = _resolve_ca_certificate(certificate, root)
    return options


def connection_failure_diagnostic(error: Exception) -> tuple[str, str]:
    if isinstance(error, DatabaseConnectionError):
        return str(error), "Check DATABASE_SSLROOTCERT points to a CA file inside the project."
    if isinstance(error, psycopg.OperationalError):
        message = str(error).lower()
        if any(
            term in message
            for term in (
                "network is unreachable",
                "no route to host",
                "network unreachable",
                "cannot assign requested address",
            )
        ):
            return (
                "DATABASE_NETWORK_UNREACHABLE",
                "Runner cannot reach the database network. An IPv6-only Supabase direct "
                "endpoint needs IPv6 connectivity; use the session pooler on port 5432 "
                "for an IPv4-only runner.",
            )
        if any(term in message for term in ("certificate verify failed", "root certificate")):
            return (
                "DATABASE_TLS_VERIFICATION_FAILED",
                "Database TLS verification failed. Set DATABASE_SSLROOTCERT to the downloaded "
                "database CA certificate path inside the project; "
                "server verification remains enabled.",
            )
        if "password authentication failed" in message:
            return (
                "DATABASE_AUTHENTICATION_FAILED",
                "Database rejected the credentials in DATABASE_URL.",
            )
        if any(term in message for term in ("could not translate host", "getaddrinfo")):
            return (
                "DATABASE_DNS_FAILED",
                "Database hostname could not be resolved; check DATABASE_URL and DNS.",
            )
        if any(term in message for term in ("timeout", "timed out")):
            return (
                "DATABASE_CONNECTION_TIMEOUT",
                "Database connection timed out; check network access and database availability.",
            )
        return (
            "DATABASE_CONNECTION_FAILED",
            "Database connection failed; check network access and database connection settings.",
        )
    return "MIGRATION_FAILED", "Database administration failed"


def connect_with_options(url: str, options: ConnectionOptions) -> psycopg.Connection:
    return psycopg.connect(
        url,
        autocommit=options.get("autocommit", False),
        connect_timeout=options.get("connect_timeout"),
        sslmode=options.get("sslmode"),
        passfile=options.get("passfile"),
        sslrootcert=options.get("sslrootcert"),
        options=options.get("options"),
        keepalives=options.get("keepalives"),
        keepalives_idle=options.get("keepalives_idle"),
        keepalives_interval=options.get("keepalives_interval"),
        keepalives_count=options.get("keepalives_count"),
        tcp_user_timeout=options.get("tcp_user_timeout"),
    )


def make_connection_factory(
    url: str, *, env: Mapping[str, str], root: Path | None = None
) -> Callable[[], psycopg.Connection]:
    options = connection_options(url, env, Path.cwd().resolve() if root is None else root)
    options["options"] = (
        "-c statement_timeout=15000 -c lock_timeout=5000 "
        "-c idle_in_transaction_session_timeout=15000"
    )
    options["keepalives"] = 1
    options["keepalives_idle"] = 10
    options["keepalives_interval"] = 5
    options["keepalives_count"] = 3
    options["tcp_user_timeout"] = 15000

    def connect() -> psycopg.Connection:
        return connect_with_options(url, options)

    return connect


def clock_timestamp(connection: psycopg.Connection) -> datetime:
    row = connection.execute("SELECT clock_timestamp()").fetchone()
    if row is None or not isinstance(row[0], datetime):
        raise RuntimeError("Missing database clock timestamp")
    return row[0]


def require_str(value: object) -> str:
    if not isinstance(value, str):
        raise TypeError("Expected string database value")
    return value


def require_optional_str(value: object) -> str | None:
    if value is not None and not isinstance(value, str):
        raise TypeError("Expected optional string database value")
    return value


def require_int(value: object) -> int:
    if type(value) is not int:
        raise TypeError("Expected integer database value")
    return value


def require_bool(value: object) -> bool:
    if not isinstance(value, bool):
        raise TypeError("Expected boolean database value")
    return value


def require_uuid(value: object) -> UUID:
    if not isinstance(value, UUID):
        raise TypeError("Expected UUID database value")
    return value


def require_datetime(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise TypeError("Expected datetime database value")
    return value


def require_optional_datetime(value: object) -> datetime | None:
    if value is not None and not isinstance(value, datetime):
        raise TypeError("Expected optional datetime database value")
    return value


def _is_object_seq(value: object) -> TypeGuard[list[object] | tuple[object, ...]]:
    return isinstance(value, (list, tuple))


def require_str_list(value: object) -> tuple[str, ...]:
    if not _is_object_seq(value):
        raise TypeError("Expected sequence of strings from database")
    return tuple(require_str(item) for item in value)
