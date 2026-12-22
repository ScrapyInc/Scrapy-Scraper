-- Intentional no-op: rollback cannot restore truncated product_embedding_revisions rows.
-- The cleared queue state is rebuilt by `embeddings-backfill --all` after a forward re-apply.
SELECT 1;
