ALTER TABLE public.products
    DROP CONSTRAINT products_chain_country_fk,
    ALTER COLUMN country_code DROP NOT NULL;

ALTER TABLE public.chains
    DROP CONSTRAINT chains_id_country_code_unique,
    DROP CONSTRAINT chains_country_code_format,
    ALTER COLUMN country_code DROP NOT NULL;
