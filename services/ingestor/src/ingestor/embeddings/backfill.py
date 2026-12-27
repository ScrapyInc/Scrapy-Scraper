from collections.abc import Callable

import psycopg

from ..config import EmbeddingSettings
from ..logging.types import Logger
from ..repository.connection import DatabaseConnectionError, require_optional_str
from ..repository.embeddings import backfill_page, queue_counts

_BACKFILL_ERRORS = (
    DatabaseConnectionError,
    psycopg.Error,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
)


def _saved_cursor(connection: psycopg.Connection) -> tuple[str | None, str | None]:
    row = connection.execute(
        "SELECT chain_id, item_code FROM public.product_embedding_backfill WHERE singleton"
    ).fetchone()
    return (
        (None, None)
        if row is None
        else (require_optional_str(row[0]), require_optional_str(row[1]))
    )


def _log_backfill_failed(logger: Logger, error: Exception) -> None:
    logger.error("embeddings.backfill_failed", "Embedding backfill stopped", error=error)


def run_embedding_backfill(
    connect: Callable[[], psycopg.Connection],
    logger: Logger,
    *,
    pages: int | None,
    page_size: int,
    restart: bool = False,
    embedding: EmbeddingSettings,
) -> int:
    scanned = eligible = registered = 0
    complete = False
    try:
        with connect() as connection:
            attempted = 0
            restarting = restart
            while pages is None or attempted < pages:
                previous = (None, None) if restarting else _saved_cursor(connection)
                page = backfill_page(
                    connection,
                    page_size,
                    restart=restarting,
                    name_terms=embedding.name_terms,
                    contract=embedding.contract,
                )
                restarting = False
                attempted += 1
                scanned += page.scanned
                eligible += page.eligible
                registered += page.registered
                complete = page.complete
                if complete or page.scanned == 0:
                    break
                if pages is not None and attempted >= pages:
                    break
                if _saved_cursor(connection) == previous:
                    break
            counts = queue_counts(connection)
    except KeyboardInterrupt:
        logger.warn("embeddings.backfill_cancelled", "Embedding backfill cancelled")
        return 130
    except _BACKFILL_ERRORS as error:
        _log_backfill_failed(logger, error)
        return 1

    logger.info(
        "embeddings.backfill_finished",
        "Embedding backfill completed" if complete else "Embedding backfill page limit reached",
        complete=complete,
        scanned_count=scanned,
        eligible_count=eligible,
        registered_count=registered,
        skipped_count=scanned - registered,
        **{f"{status}_count": count for status, count in counts.items()},
    )
    return 0
