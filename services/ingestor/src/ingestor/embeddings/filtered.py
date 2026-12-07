"""Enroll and embed catalog pages, with an optional name filter."""

from collections.abc import Callable, Iterator, Mapping, Sequence
from math import inf
from time import monotonic

import httpx
import psycopg

from ..config import ConfigurationError, load_embedding_service_settings
from ..logging.types import Logger
from ..repository.embeddings import enroll_matching_page, matching_queue_counts
from .client import NvidiaEmbedder
from .text import CONTRACT, EmbeddingContract
from .vector_store import ZillizVectorStore
from .worker import drain

_PAGE_SIZE = 250
CONTINUE_BACKFILL = 75
_TEMPORARY_PROVIDER_FAILURES = {"NVIDIA_UNAVAILABLE", "ZILLIZ_UNAVAILABLE"}


def _matching_pages(
    connection: psycopg.Connection, name_terms: Sequence[str] | None, contract: EmbeddingContract
) -> Iterator[tuple[int, ...]]:
    chains = connection.execute("SELECT id FROM public.chains ORDER BY id").fetchall()
    for (chain,) in chains:
        after = None
        while True:
            after, documents = enroll_matching_page(
                connection, chain, after, _PAGE_SIZE, name_terms=name_terms, contract=contract
            )
            if after is None:
                break
            yield documents


def run_filtered_backfill(
    connect: Callable[[], psycopg.Connection],
    env: Mapping[str, str],
    batch_size: int,
    logger: Logger,
    *,
    name_terms: Sequence[str] | None,
    dry_run: bool,
    contract: EmbeddingContract = CONTRACT,
    time_budget: int | None = None,
) -> int:
    deadline = inf if time_budget is None else monotonic() + time_budget
    try:
        with connect() as connection:
            if dry_run:
                with connection.transaction():
                    connection.execute("SET TRANSACTION READ ONLY")
                    counts = matching_queue_counts(connection, name_terms)
                logger.info("embeddings.filtered_preview", "Products in backfill scope", **counts)
                return 0

            settings = load_embedding_service_settings(env)
            before = matching_queue_counts(connection, name_terms)
            logger.info("embeddings.filtered_started", "Embedding backfill started", **before)
            stopped_for = None
            saved = 0
            with (
                httpx.Client(timeout=httpx.Timeout(10, read=60), trust_env=False) as nvidia,
                httpx.Client(timeout=10, trust_env=False) as zilliz,
            ):
                embedder = NvidiaEmbedder(nvidia, settings.nvidia_api_key, batch_size)
                store = ZillizVectorStore(
                    zilliz, settings.zilliz_uri, settings.zilliz_token, settings.zilliz_collection
                )
                for documents in _matching_pages(connection, name_terms, contract):
                    remaining = deadline - monotonic()
                    if remaining <= 0:
                        break
                    if not documents:
                        continue
                    result = drain(
                        connection,
                        embedder,
                        store,
                        batch_size=batch_size,
                        limit=len(documents),
                        time_budget=remaining,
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
        logger.error("embeddings.configuration_invalid", str(error))
        return 2
    except KeyboardInterrupt:
        logger.warn("embeddings.filtered_cancelled", "Filtered backfill cancelled")
        return 130
    except Exception as error:
        logger.error("embeddings.filtered_failed", "Filtered backfill stopped", error=error)
        return 1

    complete = not stopped_for and after["ready_count"] == after["matched_count"]
    can_resume = stopped_for in _TEMPORARY_PROVIDER_FAILURES or (
        not stopped_for and monotonic() >= deadline
    )
    will_continue = time_budget is not None and not complete and saved > 0 and can_resume
    log = logger.info if complete else logger.warn
    log(
        "embeddings.filtered_finished",
        "Embedding backfill paused for continuation" if will_continue else "Backfill pass finished",
        complete=complete,
        will_continue=will_continue,
        saved_count=saved,
        error_code=stopped_for,
        **after,
    )
    return CONTINUE_BACKFILL if will_continue else int(not complete)
