-- Run each batch in its own transaction after migration 012.
WITH batch AS (
    SELECT product.chain_id, product.item_code, chain.country_code
    FROM public.products AS product
    JOIN public.chains AS chain ON chain.id = product.chain_id
    WHERE product.country_code IS NULL AND chain.country_code IS NOT NULL
    ORDER BY product.chain_id, product.item_code
    LIMIT 5000
    FOR UPDATE OF product SKIP LOCKED
), tagged AS (
    UPDATE public.products AS product
    SET country_code = batch.country_code
    FROM batch
    WHERE product.chain_id = batch.chain_id AND product.item_code = batch.item_code
    RETURNING 1
)
SELECT count(*) AS tagged_products FROM tagged;
