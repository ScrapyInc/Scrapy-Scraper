LOCK TABLE public.product_embedding_revisions IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (
        SELECT FROM public.product_embedding_revisions WHERE vector_write_unresolved
    ) THEN
        RAISE EXCEPTION 'UNRESOLVED_VECTOR_WRITES';
    END IF;
END $$;

DROP FUNCTION public.delete_retired_embedding_revision(bigint);
ALTER TABLE public.product_embedding_revisions DROP COLUMN vector_write_unresolved;
