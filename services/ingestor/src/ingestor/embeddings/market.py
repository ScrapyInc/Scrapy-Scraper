from collections.abc import Callable, Mapping
from dataclasses import dataclass

import httpx
import psycopg

from ..config import (
    ConfigurationError,
    load_embedding_settings,
    load_vector_store_settings,
)
from ..logging.types import Logger
from ..repository.connection import DatabaseConnectionError
from ..repository.embeddings import (
    begin_ready_vector_write,
    confirm_vector_write,
    country_catalog_counts,
    lock_vector_document,
    ready_country,
    ready_country_page,
)
from .remote import RemoteError
from .vector_store import ZillizVectorStore


@dataclass(frozen=True, slots=True)
class RetagPage:
    next_after: int
    complete: bool
    updated_count: int
    superseded_count: int


def retag_country_page(
    connection: psycopg.Connection, store: ZillizVectorStore, *, after: int, limit: int
) -> RetagPage:
    rows = ready_country_page(connection, after, limit)
    updated = superseded = 0
    for document_id, country_code in rows:
        with lock_vector_document(connection, document_id) as acquired:
            if not acquired:
                raise RemoteError("VECTOR_DOCUMENT_BUSY")
            if ready_country(connection, document_id) != country_code:
                superseded += 1
                continue
            source = store.retag_source(document_id)
            if source["country_code"] == country_code:
                continue
            unresolved = begin_ready_vector_write(connection, document_id)
            if unresolved is None:
                superseded += 1
                continue
            store.retag(document_id, country_code, source)
            if not unresolved:
                confirm_vector_write(connection, document_id)
            updated += 1
    return RetagPage(rows[-1][0] if rows else after, len(rows) < limit, updated, superseded)


@dataclass(frozen=True, slots=True)
class CountryAudit:
    markets: dict[str, dict[str, int]]
    sql_ready_count: int
    vector_total_count: int

    @property
    def passed(self) -> bool:
        return self.sql_ready_count == self.vector_total_count and all(
            counts.get("invalid_product_count", 0) == 0
            and counts["missing_count"] == counts["wrong_country_count"] == 0
            and counts.get("ready_count", 0) == counts["scanned_count"] == counts["vector_count"]
            for counts in self.markets.values()
        )


def audit_countries(
    connection: psycopg.Connection, store: ZillizVectorStore, *, page_size: int
) -> CountryAudit:
    markets = country_catalog_counts(connection)
    after = 0
    while rows := ready_country_page(connection, after, page_size):
        actual = store.countries([document_id for document_id, _ in rows])
        for document_id, country in rows:
            counts = markets.setdefault(country or "unknown", {})
            counts["scanned_count"] = counts.get("scanned_count", 0) + 1
            if document_id not in actual:
                counts["missing_count"] = counts.get("missing_count", 0) + 1
            elif actual[document_id] != country:
                counts["wrong_country_count"] = counts.get("wrong_country_count", 0) + 1
        after = rows[-1][0]

    for country, counts in markets.items():
        counts["vector_count"] = 0 if country == "unknown" else store.row_count(country)
        for field in ("scanned_count", "missing_count", "wrong_country_count"):
            counts.setdefault(field, 0)
    return CountryAudit(
        markets,
        sum(counts.get("ready_count", 0) for counts in markets.values()),
        store.row_count(),
    )


def _log_country_config_error(logger: Logger, error: ConfigurationError) -> None:
    logger.error("configuration.invalid", str(error))


def _log_country_failure(logger: Logger, error: Exception, after: int) -> None:
    logger.error(
        "embeddings.country_operation_failed",
        "Country operation stopped",
        error=error,
        next_after=after,
    )


def run_country_operation(
    connect: Callable[[], psycopg.Connection],
    env: Mapping[str, str],
    logger: Logger,
    *,
    audit: bool,
    page_size: int,
    pages: int = 1,
    after: int = 0,
) -> int:
    try:
        settings = load_vector_store_settings(env)
        contract = load_embedding_settings(env).contract
        with (
            connect() as connection,
            httpx.Client(timeout=10, trust_env=False) as http,
        ):
            store = ZillizVectorStore(
                http,
                settings.zilliz_uri,
                settings.zilliz_token,
                settings.zilliz_collection,
                dimensions=contract.dimensions,
            )
            store.validate_schema()
            if audit:
                report = audit_countries(connection, store, page_size=page_size)
                logger.info(
                    "embeddings.country_audit",
                    "Compared current SQL and vector country membership",
                    ready=report.passed,
                    markets=report.markets,
                    sql_ready_count=report.sql_ready_count,
                    vector_total_count=report.vector_total_count,
                )
                return 0 if report.passed else 1
            for _ in range(pages):
                page = retag_country_page(connection, store, after=after, limit=page_size)
                after = page.next_after
                logger.info(
                    "embeddings.country_retag_page",
                    "Processed a page of current ready documents",
                    next_after=after,
                    complete=page.complete,
                    updated_count=page.updated_count,
                    superseded_count=page.superseded_count,
                )
                if page.complete:
                    break
    except ConfigurationError as error:
        _log_country_config_error(logger, error)
        return 2
    except (DatabaseConnectionError, psycopg.Error, RemoteError) as error:
        _log_country_failure(logger, error, after)
        return 1
    except KeyboardInterrupt:
        logger.warn(
            "embeddings.country_operation_cancelled",
            "Country operation cancelled",
            next_after=after,
        )
        return 130
    return 0
