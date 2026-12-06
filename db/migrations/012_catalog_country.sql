ALTER TABLE public.chains ADD COLUMN country_code text;
ALTER TABLE public.products ADD COLUMN country_code text;

-- Snapshot of the verified Israeli chain IDs at expansion, including the deferred chain.
UPDATE public.chains
SET country_code = 'IL'
WHERE id IN (
    'shufersal', 'carrefour', 'rami-levy', 'yochananof', 'osher-ad',
    'victory', 'mahsanei-hashuk', 'hatzi-hinam', 'tiv-taam', 'keshet-teamim'
);

DO $$
DECLARE unmapped jsonb;
BEGIN
    SELECT jsonb_object_agg(chain.id, (
        SELECT count(*) FROM public.products AS product WHERE product.chain_id = chain.id
    )) INTO unmapped
    FROM public.chains AS chain
    WHERE chain.country_code IS NULL;

    IF unmapped IS NOT NULL THEN
        RAISE EXCEPTION 'UNMAPPED_CATALOG_CHAINS' USING DETAIL = unmapped::text;
    END IF;
END $$;

CREATE OR REPLACE VIEW public.ready_product_embeddings AS
    SELECT revision.document_id, revision.chain_id, revision.item_code, product.country_code
    FROM public.product_embedding_revisions AS revision
    JOIN public.products AS product USING (chain_id, item_code)
    WHERE revision.is_current AND revision.status = 'ready';
