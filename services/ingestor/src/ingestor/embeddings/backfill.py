"""Resume a bounded, database-only enrollment pass through the catalog."""

from collections.abc import Callable

import psycopg

from ..config import EmbeddingSettings
from ..logging.types import Logger
from ..repository.embeddings import backfill_page, queue_counts


def run_embedding_backfill(
    connect: Callable[[], psycopg.Connection],
    logger: Logger,
    *,
    pages: int,
    page_size: int,
    restart: bool = False,
    embedding: EmbeddingSettings,
) -> int:
    scanned = eligible = registered = 0
    try:
        with connect() as connection:
            for index in range(pages):
                page = backfill_page(
                    connection,
                    page_size,
                    restart=restart and index == 0,
                    name_terms=embedding.name_terms,
                    contract=embedding.contract,
                )
                scanned += page.scanned
                eligible += page.eligible
                registered += page.registered
                if page.complete:
                    break
            counts = queue_counts(connection)
    except KeyboardInterrupt:
        logger.warn("embeddings.backfill_cancelled", "Embedding backfill cancelled")
        return 130
    except Exception as error:
        logger.error("embeddings.backfill_failed", "Embedding backfill stopped", error=error)
        return 1

    logger.info(
        "embeddings.backfill_finished",
        "Embedding backfill completed"
        if page.complete
        else "Embedding backfill page limit reached",
        complete=page.complete,
        scanned_count=scanned,
        eligible_count=eligible,
        registered_count=registered,
        skipped_count=scanned - registered,
        **{f"{status}_count": count for status, count in counts.items()},
    )
    return 0
