-- Restoring the legacy allowlist fails atomically if newer market run history exists.
ALTER TABLE public.refresh_runs DROP CONSTRAINT refresh_runs_requested_chains_check;

ALTER TABLE public.refresh_runs ADD CONSTRAINT refresh_runs_requested_chains_check CHECK (
    cardinality(requested_chains) BETWEEN 1 AND 10 AND array_ndims(requested_chains) = 1
    AND public.distinct_values(requested_chains)
    AND requested_chains <@ ARRAY['shufersal', 'carrefour', 'rami-levy', 'yochananof', 'osher-ad',
        'victory', 'mahsanei-hashuk', 'hatzi-hinam', 'tiv-taam', 'keshet-teamim']::text[]
);

DROP TRIGGER validate_refresh_chain_registry ON public.refresh_runs;
DROP FUNCTION public.validate_refresh_chain_registry();
