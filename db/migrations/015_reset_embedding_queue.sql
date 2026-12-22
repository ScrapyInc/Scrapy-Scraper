-- One-way Gemini cutover: discard legacy embedding tracking so the new contract
-- starts from an empty queue. Catalog products and prices are intentionally untouched.
TRUNCATE public.product_embedding_revisions;

UPDATE public.product_embedding_backfill
SET chain_id = NULL,
    item_code = NULL,
    complete = false,
    scope_key = NULL;
