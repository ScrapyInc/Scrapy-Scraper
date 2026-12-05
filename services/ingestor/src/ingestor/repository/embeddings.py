"""Reconcile product-scoped embedding revisions inside a catalog transaction."""

from collections.abc import Mapping

import psycopg
from psycopg.types.json import Jsonb

from ..embeddings.text import fingerprint


def reconcile(
    connection: psycopg.Connection, chain_id: str, passages: Mapping[str, str | None]
) -> None:
    """Register changed passages. The caller serializes writers for this chain."""
    if not passages:
        return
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
    connection.execute(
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
    )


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
