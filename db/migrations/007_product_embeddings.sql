CREATE TABLE public.product_embedding_revisions (
    document_id bigint GENERATED ALWAYS AS IDENTITY (START WITH 4503599627370496 MAXVALUE 9007199254740991)
        PRIMARY KEY,
    chain_id text NOT NULL REFERENCES public.chains(id),
    item_code text NOT NULL,
    passage text NOT NULL CHECK (length(passage) > 0),
    fingerprint text NOT NULL CHECK (fingerprint ~ '^[0-9a-f]{64}$'),
    is_current boolean NOT NULL DEFAULT true,
    status text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'ready', 'failed')),
    attempts integer NOT NULL DEFAULT 0 CHECK (attempts >= 0),
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    lease_token uuid,
    lease_expires_at timestamptz,
    CHECK ((lease_token IS NULL) = (lease_expires_at IS NULL)),
    CHECK (lease_token IS NULL OR (is_current AND status = 'pending'))
);

CREATE UNIQUE INDEX product_embedding_current_idx
    ON public.product_embedding_revisions (chain_id, item_code) WHERE is_current;

CREATE INDEX product_embedding_due_idx
    ON public.product_embedding_revisions (next_attempt_at, document_id)
    WHERE is_current AND status = 'pending';

REVOKE ALL ON public.product_embedding_revisions FROM PUBLIC;
ALTER TABLE public.product_embedding_revisions ENABLE ROW LEVEL SECURITY;
GRANT SELECT, INSERT, UPDATE ON public.product_embedding_revisions TO supermarket_ingestor;
CREATE POLICY embedding_ingestor ON public.product_embedding_revisions
    TO supermarket_ingestor USING (true) WITH CHECK (true);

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
            EXECUTE format(
                'REVOKE ALL ON public.product_embedding_revisions, public.ready_product_embeddings FROM %I',
                role_name
            );
        END IF;
    END LOOP;
END $$;
