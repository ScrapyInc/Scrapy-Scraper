-- Apply after old writers stop and the online backfill has handled the bulk of the catalog.
LOCK TABLE public.chains, public.products IN SHARE ROW EXCLUSIVE MODE;

UPDATE public.products AS product
SET country_code = chain.country_code
FROM public.chains AS chain
WHERE product.chain_id = chain.id
  AND product.country_code IS NULL
  AND chain.country_code COLLATE "C" ~ '^[A-Z]{2}$';

DO $$
DECLARE invalid jsonb;
BEGIN
    SELECT jsonb_object_agg(chain_id, affected_products) INTO invalid
    FROM (
        SELECT chain.id AS chain_id, count(product.item_code) AS affected_products
        FROM public.chains AS chain
        LEFT JOIN public.products AS product ON product.chain_id = chain.id
        WHERE chain.country_code IS NULL OR chain.country_code COLLATE "C" !~ '^[A-Z]{2}$'
           OR (product.item_code IS NOT NULL AND product.country_code IS DISTINCT FROM chain.country_code)
        GROUP BY chain.id
    ) AS invalid_chains;

    IF invalid IS NOT NULL THEN
        RAISE EXCEPTION 'INVALID_CATALOG_COUNTRIES' USING DETAIL = invalid::text;
    END IF;
END $$;

ALTER TABLE public.chains
    ALTER COLUMN country_code SET NOT NULL,
    ADD CONSTRAINT chains_country_code_format CHECK (country_code COLLATE "C" ~ '^[A-Z]{2}$'),
    ADD CONSTRAINT chains_id_country_code_unique UNIQUE (id, country_code);

ALTER TABLE public.products
    ALTER COLUMN country_code SET NOT NULL,
    ADD CONSTRAINT products_chain_country_fk
        FOREIGN KEY (chain_id, country_code) REFERENCES public.chains (id, country_code);
