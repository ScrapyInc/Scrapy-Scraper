from collections.abc import Callable, Iterator, Mapping, Sequence

import httpx
import psycopg

from ..config import ConfigurationError, load_embedding_service_settings
from ..logging.types import Logger
from ..repository.connection import DatabaseConnectionError, require_str
from ..repository.embeddings import enroll_matching_page, matching_queue_counts
from .client import GeminiEmbedder
from .remote import RemoteError
from .text import CONTRACT, EmbeddingContract
from .vector_store import ZillizVectorStore
from .worker import drain

_PAGE_SIZE = 250
_FILTERED_ERRORS = (
    DatabaseConnectionError,
    RemoteError,
    psycopg.Error,
    httpx.HTTPError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
)


def _log_filtered_config_error(logger: Logger, error: ConfigurationError) -> None:
    logger.error("embeddings.configuration_invalid", str(error))


def _log_filtered_failure(logger: Logger, error: Exception) -> None:
    logger.error("embeddings.filtered_failed", "Filtered backfill stopped", error=error)


def _matching_pages(
    connection: psycopg.Connection, name_terms: Sequence[str], contract: EmbeddingContract
) -> Iterator[tuple[int, ...]]:
    chains = connection.execute("SELECT id FROM public.chains ORDER BY id").fetchall()
    for row in chains:
        chain = require_str(row[0])
        after: str | None = None
        while True:
            after, documents = enroll_matching_page(
                connection, chain, after, _PAGE_SIZE, name_terms=name_terms, contract=contract
            )
            if after is None:
                break
            if documents:
                yield documents


def run_filtered_backfill(
    connect: Callable[[], psycopg.Connection],
    env: Mapping[str, str],
    batch_size: int,
    logger: Logger,
    *,
    name_terms: Sequence[str],
    dry_run: bool,
    contract: EmbeddingContract = CONTRACT,
) -> int:
    try:
        with connect() as connection:
            if dry_run:
                with connection.transaction():
                    connection.execute("SET TRANSACTION READ ONLY")
                    counts = matching_queue_counts(connection, name_terms)
                logger.info("embeddings.filtered_preview", "Matching product names", **counts)
                return 0

            settings = load_embedding_service_settings(env)
            before = matching_queue_counts(connection, name_terms)
            logger.info("embeddings.filtered_started", "Filtered backfill started", **before)
            stopped_for: str | None = None
            saved = 0
            with (
                httpx.Client(timeout=httpx.Timeout(10, read=60), trust_env=False) as gemini,
                httpx.Client(timeout=10, trust_env=False) as zilliz,
            ):
                embedder = GeminiEmbedder(
                    gemini, settings.embedding_api_key, settings.embedding_base_url, batch_size
                )
                store = ZillizVectorStore(
                    zilliz,
                    settings.zilliz_uri,
                    settings.zilliz_token,
                    settings.zilliz_collection,
                    dimensions=contract.dimensions,
                )
                for documents in _matching_pages(connection, name_terms, contract):
                    result = drain(
                        connection,
                        embedder,
                        store,
                        batch_size=batch_size,
                        limit=len(documents),
                        time_budget=600,
                        document_ids=documents,
                    )
                    saved += result.ready
                    logger.info(
                        "embeddings.filtered_page",
                        "Filtered page processed",
                        ready_count=result.ready,
                        saved_count=saved,
                        failed_count=result.failed,
                        contract_mismatch_count=result.contract_mismatches,
                        retry_count=result.retry,
                        stale_count=result.stale,
                        error_code=result.stopped_for,
                        remote_http_status=result.remote_http_status,
                        remote_transport_error=result.remote_transport_error,
                    )
                    if result.stopped_for:
                        stopped_for = result.stopped_for
                        break
            after = matching_queue_counts(connection, name_terms)
    except ConfigurationError as error:
        _log_filtered_config_error(logger, error)
        return 2
    except KeyboardInterrupt:
        logger.warn("embeddings.filtered_cancelled", "Filtered backfill cancelled")
        return 130
    except _FILTERED_ERRORS as error:
        _log_filtered_failure(logger, error)
        return 1

    complete = not stopped_for and after["ready_count"] == after["matched_count"]
    log = logger.info if complete else logger.warn
    log(
        "embeddings.filtered_finished",
        "Filtered backfill finished",
        complete=complete,
        saved_count=saved,
        error_code=stopped_for,
        **after,
    )
    return int(not complete)
