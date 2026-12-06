ALTER TABLE public.product_embedding_revisions
    ADD COLUMN vector_write_unresolved boolean NOT NULL DEFAULT false;

CREATE FUNCTION public.delete_retired_embedding_revision(target_document_id bigint)
RETURNS boolean
LANGUAGE sql
SECURITY DEFINER
SET search_path = pg_catalog, pg_temp
AS $$
    WITH removed AS (
        DELETE FROM public.product_embedding_revisions
        WHERE document_id = target_document_id
          AND NOT is_current
          AND NOT vector_write_unresolved
        RETURNING document_id
    )
    SELECT EXISTS (SELECT FROM removed);
$$;

REVOKE ALL ON FUNCTION public.delete_retired_embedding_revision(bigint)
    FROM PUBLIC, supermarket_search, supermarket_control;
DO $$ DECLARE role_name text; BEGIN
    FOREACH role_name IN ARRAY ARRAY['anon','authenticated','service_role'] LOOP
        IF EXISTS (SELECT 1 FROM pg_roles WHERE rolname = role_name) THEN
            EXECUTE format(
                'REVOKE ALL ON FUNCTION public.delete_retired_embedding_revision(bigint) FROM %I',
                role_name
            );
        END IF;
    END LOOP;
END $$;
GRANT EXECUTE ON FUNCTION public.delete_retired_embedding_revision(bigint) TO supermarket_ingestor;
