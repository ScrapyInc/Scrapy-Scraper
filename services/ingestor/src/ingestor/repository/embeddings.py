"""Reconcile product-scoped embedding revisions inside a catalog transaction."""

from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from ..embeddings.text import embedding_text, fingerprint
from .admission import _require_idle, _timeouts


def reconcile(
    connection: psycopg.Connection, chain_id: str, passages: Mapping[str, str | None]
) -> int:
    """Register changed passages. The caller serializes writers for this chain."""
    if not passages:
        return 0
    candidates = Jsonb(
        [
            {
                "item_code": code,
                "passage": passage,
                "fingerprint": None if passage is None else fingerprint(passage),
            }
            for code, passage in passages.items()
        ]
    )
    connection.execute(
        """
        UPDATE public.product_embedding_revisions AS revision
        SET is_current = false, lease_token = NULL, lease_expires_at = NULL
        FROM jsonb_to_recordset(%s) AS candidate(item_code text, fingerprint text)
        WHERE revision.chain_id = %s AND revision.item_code = candidate.item_code
          AND revision.is_current AND revision.fingerprint IS DISTINCT FROM candidate.fingerprint
        """,
        (candidates, chain_id),
    )
    return connection.execute(
        """
        INSERT INTO public.product_embedding_revisions (chain_id, item_code, passage, fingerprint)
        SELECT %s, item_code, passage, fingerprint
        FROM jsonb_to_recordset(%s) AS candidate(item_code text, passage text, fingerprint text)
        WHERE fingerprint IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM public.product_embedding_revisions AS revision
              WHERE revision.chain_id = %s AND revision.item_code = candidate.item_code
                AND revision.is_current
          )
        """,
        (chain_id, candidates, chain_id),
    ).rowcount


def lock_catalog(connection: psycopg.Connection, chain_id: str) -> None:
    """Serialize catalog replacement and embedding reconciliation for a chain."""
    connection.execute("SELECT id FROM public.chains WHERE id = %s FOR NO KEY UPDATE", (chain_id,))


def retire_removed(connection: psycopg.Connection, chain_id: str) -> None:
    """Retire mappings whose products disappeared from the replacement catalog."""
    connection.execute(
        """
        UPDATE public.product_embedding_revisions AS revision
        SET is_current = false, lease_token = NULL, lease_expires_at = NULL
        WHERE revision.chain_id = %s AND revision.is_current
          AND NOT EXISTS (
              SELECT 1 FROM public.products AS product
              WHERE product.chain_id = revision.chain_id AND product.item_code = revision.item_code
          )
        """,
        (chain_id,),
    )


@dataclass(frozen=True, slots=True)
class ClaimedEmbedding:
    document_id: int
    passage: str = field(repr=False)
    fingerprint: str
    attempts: int
    token: UUID = field(repr=False)


def claim_due(
    connection: psycopg.Connection, limit: int, *, lease_seconds: int = 120
) -> tuple[ClaimedEmbedding, ...]:
    """Claim current, due work and commit before returning passages."""
    _require_idle(connection)
    token = uuid4()
    with connection.transaction():
        _timeouts(connection)
        rows = connection.execute(
            """
            WITH due AS (
                SELECT document_id
                FROM public.product_embedding_revisions
                WHERE is_current AND status = 'pending'
                  AND next_attempt_at <= statement_timestamp()
                  AND (lease_expires_at IS NULL OR lease_expires_at <= statement_timestamp())
                ORDER BY next_attempt_at, document_id
                LIMIT %s FOR UPDATE SKIP LOCKED
            )
            UPDATE public.product_embedding_revisions AS revision
            SET lease_token = %s, lease_expires_at = statement_timestamp() + %s,
                attempts = attempts + 1
            FROM due
            WHERE revision.document_id = due.document_id
            RETURNING revision.document_id, passage, fingerprint, attempts, lease_token
            """,
            (limit, token, timedelta(seconds=lease_seconds)),
        ).fetchall()
    return tuple(ClaimedEmbedding(*row) for row in rows)


def finish_claim(
    connection: psycopg.Connection,
    job: ClaimedEmbedding,
    *,
    status: str,
    delay_seconds: float = 0,
) -> bool:
    """Only a current revision with a live matching lease can change its outcome."""
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        return (
            connection.execute(
                """
            UPDATE public.product_embedding_revisions
            SET status = %s, next_attempt_at = statement_timestamp() + %s,
                lease_token = NULL, lease_expires_at = NULL
            WHERE document_id = %s AND is_current AND status = 'pending'
              AND lease_token = %s AND lease_expires_at > clock_timestamp()
            """,
                (status, timedelta(seconds=delay_seconds), job.document_id, job.token),
            ).rowcount
            == 1
        )


@dataclass(frozen=True, slots=True)
class BackfillPage:
    scanned: int = 0
    eligible: int = 0
    registered: int = 0
    complete: bool = False


def backfill_page(
    connection: psycopg.Connection, limit: int, *, restart: bool = False
) -> BackfillPage:
    """Visit a bounded keyset page and commit its cursor with the revisions."""
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        chain_id, last_code, complete = connection.execute(
            "SELECT chain_id, item_code, complete FROM public.product_embedding_backfill "
            "WHERE singleton FOR UPDATE"
        ).fetchone()
        if restart:
            chain_id, last_code, complete = None, None, False
        if complete:
            return BackfillPage(complete=True)

        chains = connection.execute(
            "SELECT id FROM public.chains WHERE id >= coalesce(%s, '') ORDER BY id",
            (chain_id,),
        ).fetchall()
        for (chain,) in chains:
            lock_catalog(connection, chain)
            after = last_code if chain == chain_id else None
            rows = connection.execute(
                """
                SELECT item_code, item_name, manufacture_name, manufacture_item_description,
                       quantity, unit_qty
                FROM public.products
                WHERE chain_id = %s AND item_code > coalesce(%s, '')
                ORDER BY item_code
                LIMIT %s
                """,
                (chain, after, limit),
            ).fetchall()
            if not rows:
                continue
            passages = {
                code: embedding_text(
                    {
                        "item_name": title,
                        "manufacture_name": manufacturer,
                        "manufacture_item_description": description,
                        "quantity": quantity,
                        "unit_qty": unit,
                    }
                )
                for code, title, manufacturer, description, quantity, unit in rows
            }
            registered = reconcile(connection, chain, passages)
            connection.execute(
                "UPDATE public.product_embedding_backfill "
                "SET chain_id=%s, item_code=%s, complete=false WHERE singleton",
                (chain, rows[-1][0]),
            )
            return BackfillPage(
                len(rows), sum(value is not None for value in passages.values()), registered
            )

        connection.execute(
            "UPDATE public.product_embedding_backfill SET chain_id=NULL, item_code=NULL, "
            "complete=true WHERE singleton"
        )
        return BackfillPage(complete=True)


def queue_counts(connection: psycopg.Connection) -> dict[str, int]:
    pending, ready, failed, superseded = connection.execute(
        """
        SELECT count(*) FILTER (WHERE is_current AND status = 'pending'),
               count(*) FILTER (WHERE is_current AND status = 'ready'),
               count(*) FILTER (WHERE is_current AND status = 'failed'),
               count(*) FILTER (WHERE NOT is_current)
        FROM public.product_embedding_revisions
        """
    ).fetchone()
    return {"pending": pending, "ready": ready, "failed": failed, "superseded": superseded}
