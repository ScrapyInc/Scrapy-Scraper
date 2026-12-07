DROP VIEW public.ready_product_embeddings;

CREATE VIEW public.ready_product_embeddings AS
    SELECT revision.document_id, revision.chain_id, revision.item_code
    FROM public.product_embedding_revisions AS revision
    JOIN public.products USING (chain_id, item_code)
    WHERE revision.is_current AND revision.status = 'ready';

REVOKE ALL ON public.ready_product_embeddings FROM PUBLIC;
GRANT SELECT ON public.ready_product_embeddings TO supermarket_search, supermarket_ingestor;

DO $$ DECLARE role_name text; BEGIN
    FOREACH role_name IN ARRAY ARRAY['anon','authenticated','service_role'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('REVOKE ALL ON public.ready_product_embeddings FROM %I', role_name);
        END IF;
    END LOOP;
END $$;

ALTER TABLE public.products DROP COLUMN country_code;
ALTER TABLE public.chains DROP COLUMN country_code;
