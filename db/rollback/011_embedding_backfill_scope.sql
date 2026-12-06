LOCK TABLE public.product_embedding_backfill IN ACCESS EXCLUSIVE MODE;
UPDATE public.product_embedding_backfill
SET chain_id = NULL, item_code = NULL, complete = false
WHERE scope_key IS NOT NULL;
ALTER TABLE public.product_embedding_backfill DROP COLUMN scope_key;
