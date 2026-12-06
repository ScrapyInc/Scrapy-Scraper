ALTER TABLE public.refresh_runs DROP CONSTRAINT refresh_runs_requested_chains_check;

ALTER TABLE public.refresh_runs ADD CONSTRAINT refresh_runs_requested_chains_check CHECK (
    cardinality(requested_chains) BETWEEN 1 AND 10 AND array_ndims(requested_chains) = 1
    AND public.distinct_values(requested_chains)
);

CREATE FUNCTION public.validate_refresh_chain_registry() RETURNS trigger
LANGUAGE plpgsql
SET search_path = pg_catalog, pg_temp
AS $$
BEGIN
    IF EXISTS (
        SELECT 1 FROM unnest(NEW.requested_chains) AS requested(id)
        WHERE NOT EXISTS (SELECT 1 FROM public.chains AS chain WHERE chain.id = requested.id)
    ) THEN
        RAISE EXCEPTION 'INVALID_REQUESTED_CHAINS' USING ERRCODE = '23514';
    END IF;
    RETURN NEW;
END;
$$;

REVOKE ALL ON FUNCTION public.validate_refresh_chain_registry() FROM PUBLIC;
CREATE TRIGGER validate_refresh_chain_registry
    BEFORE INSERT OR UPDATE OF requested_chains ON public.refresh_runs
    FOR EACH ROW EXECUTE FUNCTION public.validate_refresh_chain_registry();
