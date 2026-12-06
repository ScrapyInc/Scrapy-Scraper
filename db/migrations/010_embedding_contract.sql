-- NULL represents the original embedding contract, including for existing rows.
ALTER TABLE public.product_embedding_revisions ADD COLUMN contract jsonb;
