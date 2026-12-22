"""Reconcile product-scoped embedding revisions inside a catalog transaction."""

import json
from collections import defaultdict
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from dataclasses import asdict, dataclass, field
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
from psycopg.types.json import Jsonb

from ..embeddings.text import (
    CONTRACT,
    EmbeddingContract,
    contract_from_record,
    embedding_text,
    fingerprint,
)
from .admission import _require_idle, _timeouts


def reconcile(
    connection: psycopg.Connection,
    chain_id: str,
    passages: Mapping[str, str | None],
    *,
    contract: EmbeddingContract = CONTRACT,
) -> int:
    """Register changed passages. The caller serializes writers for this chain."""
    if not passages:
        return 0
    candidates = Jsonb(
        [
            {
                "item_code": code,
                "passage": passage,
                "fingerprint": None if passage is None else fingerprint(passage, contract),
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
        INSERT INTO public.product_embedding_revisions
            (chain_id, item_code, passage, fingerprint, contract)
        SELECT %s, item_code, passage, fingerprint, %s
        FROM jsonb_to_recordset(%s) AS candidate(item_code text, passage text, fingerprint text)
        WHERE fingerprint IS NOT NULL
          AND NOT EXISTS (
              SELECT 1 FROM public.product_embedding_revisions AS revision
              WHERE revision.chain_id = %s AND revision.item_code = candidate.item_code
                AND revision.is_current
          )
        """,
        (chain_id, None if contract == CONTRACT else Jsonb(asdict(contract)), candidates, chain_id),
    ).rowcount


def reconcile_publication(
    connection: psycopg.Connection,
    chain_id: str,
    products: Mapping[str, Mapping[str, str]],
    *,
    contract: EmbeddingContract = CONTRACT,
) -> None:
    """Enroll every current product under the active contract.

    Revisions enrolled under a previous contract are replaced when the active
    contract changes (for example a new model or embedding dimensions); a
    per-row contract stored earlier never pins a product to a stale contract.
    """
    passages = {code: embedding_text(fields, contract) for code, fields in products.items()}
    reconcile(connection, chain_id, passages, contract=contract)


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


def ready_country_page(
    connection: psycopg.Connection, after: int, limit: int
) -> tuple[tuple[int, str], ...]:
    return tuple(
        connection.execute(
            "SELECT document_id,country_code FROM public.ready_product_embeddings "
            "WHERE document_id > %s ORDER BY document_id LIMIT %s",
            (after, limit),
        )
    )


def ready_country(connection: psycopg.Connection, document_id: int) -> str | None:
    row = connection.execute(
        "SELECT country_code FROM public.ready_product_embeddings WHERE document_id=%s",
        (document_id,),
    ).fetchone()
    return None if row is None else row[0]


def country_catalog_counts(connection: psycopg.Connection) -> dict[str, dict[str, int]]:
    rows = connection.execute(
        """
        SELECT chain.country_code,
               count(*) FILTER (WHERE product.country_code IS DISTINCT FROM chain.country_code
                                OR product.country_code IS NULL),
               count(*) FILTER (WHERE revision.status = 'pending'),
               count(*) FILTER (WHERE revision.status = 'failed'),
               count(*) FILTER (WHERE revision.status = 'ready'),
               count(*) FILTER (WHERE revision.status IS NULL AND
                   coalesce(product.item_name, '') !~ '[^[:space:]]' AND
                   coalesce(product.manufacture_item_description, '') !~ '[^[:space:]]'),
               count(*) FILTER (WHERE revision.status IS NULL AND
                   (coalesce(product.item_name, '') ~ '[^[:space:]]' OR
                    coalesce(product.manufacture_item_description, '') ~ '[^[:space:]]'))
        FROM public.products AS product
        LEFT JOIN public.chains AS chain ON chain.id = product.chain_id
        LEFT JOIN public.product_embedding_revisions AS revision
            ON revision.chain_id = product.chain_id AND revision.item_code = product.item_code
            AND revision.is_current
        GROUP BY chain.country_code
        """
    )
    keys = (
        "invalid_product_count",
        "pending_count",
        "failed_count",
        "ready_count",
        "no_title_or_description_count",
        "unenrolled_count",
    )
    return {country or "unknown": dict(zip(keys, counts, strict=True)) for country, *counts in rows}


def retired_document_page(
    connection: psycopg.Connection, after: int, limit: int
) -> tuple[int, ...]:
    return tuple(
        document_id
        for (document_id,) in connection.execute(
            """
            SELECT document_id FROM public.product_embedding_revisions
            WHERE NOT is_current AND NOT vector_write_unresolved AND document_id > %s
            ORDER BY document_id LIMIT %s
            """,
            (after, limit),
        )
    )


def retired_vector_counts(connection: psycopg.Connection) -> tuple[int, int]:
    return connection.execute(
        "SELECT count(*), count(*) FILTER (WHERE vector_write_unresolved) "
        "FROM public.product_embedding_revisions WHERE NOT is_current"
    ).fetchone()


def delete_retired_revision(connection: psycopg.Connection, document_id: int) -> bool:
    """Remove the retired revision after the caller confirms remote deletion."""
    row = connection.execute(
        "SELECT public.delete_retired_embedding_revision(%s::bigint)", (document_id,)
    ).fetchone()
    return row == (True,)


@contextmanager
def lock_vector_document(connection: psycopg.Connection, document_id: int) -> Iterator[bool]:
    """Keep writes and deletes exclusive without holding a database transaction over HTTP."""
    _require_idle(connection)
    acquired = connection.execute(
        "SELECT pg_try_advisory_lock(%s::bigint)", (document_id,)
    ).fetchone() == (True,)
    try:
        yield acquired
    finally:
        if acquired and not connection.closed:
            connection.execute("SELECT pg_advisory_unlock(%s::bigint)", (document_id,))


def revision_is_deletable(connection: psycopg.Connection, document_id: int) -> bool | None:
    """Return None if the revision has already been removed."""
    row = connection.execute(
        "SELECT NOT is_current AND NOT vector_write_unresolved "
        "FROM public.product_embedding_revisions WHERE document_id=%s",
        (document_id,),
    ).fetchone()
    return None if row is None else row[0]


@dataclass(frozen=True, slots=True)
class ClaimedEmbedding:
    document_id: int
    passage: str = field(repr=False)
    fingerprint: str
    attempts: int
    token: UUID = field(repr=False)
    country_code: str
    contract: EmbeddingContract = CONTRACT


def begin_vector_writes(
    connection: psycopg.Connection, jobs: Sequence[ClaimedEmbedding]
) -> dict[int, bool]:
    """Commit markers before remote writes and return prior flags for live claims by ID.

    The caller holds document advisory locks from before this call through completion.
    """
    _require_idle(connection)
    if not jobs:
        return {}

    with connection.transaction():
        _timeouts(connection)
        rows = connection.execute(
            """
            WITH locked AS MATERIALIZED (
                SELECT revision.document_id, revision.lease_expires_at,
                       revision.vector_write_unresolved
                FROM public.product_embedding_revisions AS revision
                JOIN unnest(%s::bigint[], %s::uuid[]) AS claim(document_id, token)
                  ON revision.document_id = claim.document_id AND revision.lease_token = claim.token
                WHERE revision.is_current AND revision.status = 'pending'
                  AND revision.lease_expires_at > statement_timestamp()
                ORDER BY revision.document_id
                FOR UPDATE OF revision
            )
            UPDATE public.product_embedding_revisions AS revision
            SET vector_write_unresolved = true
            FROM locked
            WHERE revision.document_id = locked.document_id
              AND locked.lease_expires_at > clock_timestamp()
            RETURNING locked.document_id, locked.vector_write_unresolved
            """,
            ([job.document_id for job in jobs], [job.token for job in jobs]),
        ).fetchall()
    return dict(rows)


def finish_vector_writes(
    connection: psycopg.Connection,
    jobs: Sequence[ClaimedEmbedding],
    prior_unresolved: Mapping[int, bool],
) -> tuple[int, int]:
    """Finish confirmed writes using the flags from begin_vector_writes. Return ready, stale."""
    _require_idle(connection)
    marked_jobs = [job for job in jobs if job.document_id in prior_unresolved]
    if not marked_jobs:
        return 0, len(jobs)

    with connection.transaction():
        _timeouts(connection)
        ready = connection.execute(
            """
            WITH locked AS MATERIALIZED (
                SELECT revision.document_id, revision.lease_expires_at, claim.prior_unresolved
                FROM public.product_embedding_revisions AS revision
                JOIN unnest(%s::bigint[], %s::uuid[], %s::boolean[])
                    AS claim(document_id, token, prior_unresolved)
                  ON revision.document_id = claim.document_id AND revision.lease_token = claim.token
                WHERE revision.is_current AND revision.status = 'pending'
                  AND revision.vector_write_unresolved
                  AND revision.lease_expires_at > statement_timestamp()
                ORDER BY revision.document_id
                FOR UPDATE OF revision
            )
            UPDATE public.product_embedding_revisions AS revision
            SET status = 'ready', next_attempt_at = statement_timestamp(),
                lease_token = NULL, lease_expires_at = NULL,
                vector_write_unresolved = locked.prior_unresolved
            FROM locked
            WHERE revision.document_id = locked.document_id
              AND locked.lease_expires_at > clock_timestamp()
            """,
            (
                [job.document_id for job in marked_jobs],
                [job.token for job in marked_jobs],
                [prior_unresolved[job.document_id] for job in marked_jobs],
            ),
        ).rowcount
        connection.execute(
            """
            UPDATE public.product_embedding_revisions AS revision
            SET vector_write_unresolved = claim.prior_unresolved,
                lease_token = NULL, lease_expires_at = NULL
            FROM unnest(%s::bigint[], %s::uuid[], %s::boolean[])
                AS claim(document_id, token, prior_unresolved)
            WHERE revision.document_id = claim.document_id
              AND NOT revision.is_current
              AND (
                    revision.lease_token = claim.token
                    OR revision.lease_token IS NULL
              )
            """,
            (
                [job.document_id for job in marked_jobs],
                [job.token for job in marked_jobs],
                [prior_unresolved[job.document_id] for job in marked_jobs],
            ),
        )
    return ready, len(jobs) - ready


def begin_vector_write(connection: psycopg.Connection, job: ClaimedEmbedding) -> bool | None:
    """Commit the write marker, returning its previous value or None for a stale claim."""
    return begin_vector_writes(connection, (job,)).get(job.document_id)


def begin_ready_vector_write(connection: psycopg.Connection, document_id: int) -> bool | None:
    """Mark an in-place write before HTTP so ambiguous outcomes block retirement cleanup."""
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        row = connection.execute(
            "SELECT vector_write_unresolved FROM public.product_embedding_revisions "
            "WHERE document_id=%s AND is_current AND status='ready' FOR UPDATE",
            (document_id,),
        ).fetchone()
        if row is None:
            return None
        connection.execute(
            "UPDATE public.product_embedding_revisions SET vector_write_unresolved=true "
            "WHERE document_id=%s",
            (document_id,),
        )
        return row[0]


def confirm_vector_write(connection: psycopg.Connection, document_id: int) -> None:
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        connection.execute(
            "UPDATE public.product_embedding_revisions SET vector_write_unresolved=false "
            "WHERE document_id=%s",
            (document_id,),
        )


def claim_due(
    connection: psycopg.Connection,
    limit: int,
    *,
    lease_seconds: int = 120,
    document_ids: Sequence[int] | None = None,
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
                  AND (%(ids)s::bigint[] IS NULL OR document_id = ANY(%(ids)s::bigint[]))
                  AND next_attempt_at <= statement_timestamp()
                  AND (lease_expires_at IS NULL OR lease_expires_at <= statement_timestamp())
                ORDER BY next_attempt_at, document_id
                LIMIT %(limit)s FOR UPDATE SKIP LOCKED
            )
            UPDATE public.product_embedding_revisions AS revision
            SET lease_token = %(token)s, lease_expires_at = statement_timestamp() + %(lease)s,
                attempts = attempts + 1
            FROM due, public.chains AS chain
            WHERE revision.document_id = due.document_id AND revision.chain_id = chain.id
            RETURNING revision.document_id, passage, fingerprint, attempts, lease_token,
                      chain.country_code, contract
            """,
            {
                "ids": None if document_ids is None else list(document_ids),
                "limit": limit,
                "token": token,
                "lease": timedelta(seconds=lease_seconds),
            },
        ).fetchall()
    return tuple(ClaimedEmbedding(*row[:-1], contract_from_record(row[-1])) for row in rows)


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


def _catalog_page(
    connection: psycopg.Connection,
    chain: str,
    after: str | None,
    limit: int,
    *,
    name_terms: Sequence[str] | None = None,
    contract: EmbeddingContract = CONTRACT,
) -> dict[str, str | None]:
    rows = connection.execute(
        """
        SELECT item_code, item_name, manufacture_name, manufacture_item_description,
               quantity, unit_qty
        FROM public.products
        WHERE chain_id = %(chain)s AND item_code > coalesce(%(after)s, '')
          AND (%(terms)s::text[] IS NULL OR name_tokens && %(terms)s::text[])
        ORDER BY item_code
        LIMIT %(limit)s
        """,
        {
            "chain": chain,
            "after": after,
            "limit": limit,
            "terms": None if name_terms is None else list(name_terms),
        },
    ).fetchall()
    return {
        code: embedding_text(
            {
                "item_name": title,
                "manufacture_name": manufacturer,
                "manufacture_item_description": description,
                "quantity": quantity,
                "unit_qty": unit,
            },
            contract,
        )
        for code, title, manufacturer, description, quantity, unit in rows
    }


def enroll_matching_page(
    connection: psycopg.Connection,
    chain: str,
    after: str | None,
    limit: int,
    *,
    name_terms: Sequence[str],
    contract: EmbeddingContract = CONTRACT,
) -> tuple[str | None, tuple[int, ...]]:
    """Enroll one page under the publication lock and return only its exact revision IDs."""
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        lock_catalog(connection, chain)
        passages = _catalog_page(
            connection, chain, after, limit, name_terms=name_terms, contract=contract
        )
        if not passages:
            return None, ()
        reconcile(connection, chain, passages, contract=contract)
        rows = connection.execute(
            """
            SELECT document_id FROM public.product_embedding_revisions
            WHERE chain_id = %s AND is_current AND item_code = ANY(%s)
            """,
            (chain, [code for code, passage in passages.items() if passage is not None]),
        ).fetchall()
        return next(reversed(passages)), tuple(document_id for (document_id,) in rows)


def matching_queue_counts(
    connection: psycopg.Connection, name_terms: Sequence[str]
) -> dict[str, int]:
    matched, ready, pending, failed = connection.execute(
        """
        SELECT count(*), count(*) FILTER (WHERE revision.status = 'ready'),
               count(*) FILTER (WHERE revision.status = 'pending'),
               count(*) FILTER (WHERE revision.status = 'failed')
        FROM public.products AS product
        LEFT JOIN public.product_embedding_revisions AS revision
            ON revision.chain_id = product.chain_id AND revision.item_code = product.item_code
            AND revision.is_current
        WHERE product.name_tokens && %s::text[]
        """,
        (list(name_terms),),
    ).fetchone()
    return {
        "matched_count": matched,
        "ready_count": ready,
        "pending_count": pending,
        "failed_count": failed,
        "unenrolled_count": matched - ready - pending - failed,
    }


def enroll_pilot(connection: psycopg.Connection) -> tuple[tuple[int, ...], tuple[int, int]]:
    """Enroll one 64-row catalog page containing a duplicate passage on an empty queue."""
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        # Keep the same lock order as backfill. A repeated pilot must not expand its cohort.
        connection.execute(
            "SELECT singleton FROM public.product_embedding_backfill FOR UPDATE NOWAIT"
        )
        if connection.execute(
            "SELECT EXISTS (SELECT 1 FROM public.product_embedding_revisions)"
        ).fetchone()[0]:
            raise ValueError("EMBEDDING_PILOT_QUEUE_NOT_EMPTY")
        chains = connection.execute("SELECT id FROM public.chains ORDER BY id").fetchall()
        for (chain,) in chains:
            lock_catalog(connection, chain)
            passages = _catalog_page(connection, chain, None, 64)
            by_passage: dict[str, list[str]] = defaultdict(list)
            for code, passage in passages.items():
                if passage is not None:
                    by_passage[passage].append(code)
            pair = next((codes[:2] for codes in by_passage.values() if len(codes) >= 2), None)
            if pair is None:
                continue
            reconcile(connection, chain, passages)
            documents = dict(
                connection.execute(
                    """
                    SELECT item_code, document_id FROM public.product_embedding_revisions
                    WHERE chain_id = %s AND is_current AND item_code = ANY(%s)
                    """,
                    (chain, list(passages)),
                ).fetchall()
            )
            return tuple(documents.values()), (documents[pair[0]], documents[pair[1]])
    raise ValueError("EMBEDDING_PILOT_COHORT_UNAVAILABLE")


def backfill_page(
    connection: psycopg.Connection,
    limit: int,
    *,
    restart: bool = False,
    name_terms: Sequence[str] = (),
    contract: EmbeddingContract = CONTRACT,
) -> BackfillPage:
    """Visit a bounded keyset page and commit its cursor with the revisions."""
    terms = sorted(set(name_terms))
    scope_key = (
        None
        if not terms and contract == CONTRACT
        else fingerprint(json.dumps(terms, ensure_ascii=False), contract)
    )
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        chain_id, last_code, complete, previous_scope_key = connection.execute(
            "SELECT chain_id, item_code, complete, scope_key "
            "FROM public.product_embedding_backfill WHERE singleton FOR UPDATE"
        ).fetchone()
        if restart or scope_key != previous_scope_key:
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
            passages = _catalog_page(
                connection, chain, after, limit, name_terms=terms or None, contract=contract
            )
            if not passages:
                continue
            registered = reconcile(connection, chain, passages, contract=contract)
            connection.execute(
                "UPDATE public.product_embedding_backfill "
                "SET chain_id=%s, item_code=%s, complete=false, scope_key=%s WHERE singleton",
                (chain, next(reversed(passages)), scope_key),
            )
            return BackfillPage(
                len(passages),
                sum(value is not None for value in passages.values()),
                registered,
            )

        connection.execute(
            "UPDATE public.product_embedding_backfill SET chain_id=NULL, item_code=NULL, "
            "complete=true, scope_key=%s WHERE singleton",
            (scope_key,),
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
