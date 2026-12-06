-- NULL preserves the original full-catalog cursor under the default contract.
ALTER TABLE public.product_embedding_backfill
    ADD COLUMN scope_key text CHECK (scope_key ~ '^[0-9a-f]{64}$');
