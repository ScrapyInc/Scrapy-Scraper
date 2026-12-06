LOCK TABLE public.product_embedding_revisions IN ACCESS EXCLUSIVE MODE;
DO $$ BEGIN
    IF EXISTS (SELECT 1 FROM public.product_embedding_revisions WHERE contract IS NOT NULL) THEN
        RAISE EXCEPTION 'CUSTOM_EMBEDDING_CONTRACTS_PRESENT';
    END IF;
END $$;
ALTER TABLE public.product_embedding_revisions DROP COLUMN contract;
