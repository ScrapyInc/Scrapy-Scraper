CREATE TABLE public.product_embedding_backfill (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    chain_id text REFERENCES public.chains(id),
    item_code text,
    complete boolean NOT NULL DEFAULT false,
    CHECK (item_code IS NULL OR chain_id IS NOT NULL)
);
INSERT INTO public.product_embedding_backfill DEFAULT VALUES;

REVOKE ALL ON public.product_embedding_backfill FROM PUBLIC;
ALTER TABLE public.product_embedding_backfill ENABLE ROW LEVEL SECURITY;
GRANT SELECT, UPDATE ON public.product_embedding_backfill TO supermarket_ingestor;
CREATE POLICY embedding_backfill_ingestor ON public.product_embedding_backfill
    TO supermarket_ingestor USING (true) WITH CHECK (true);
DO $$ DECLARE role_name text; BEGIN
    FOREACH role_name IN ARRAY ARRAY['anon','authenticated','service_role'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format('REVOKE ALL ON public.product_embedding_backfill FROM %I', role_name);
        END IF;
    END LOOP;
END $$;
