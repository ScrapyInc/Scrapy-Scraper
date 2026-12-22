# Scraper operator runbook

## Setup and schema

Follow [configuration](configuration.md), then from the repository root:

```powershell
& .venv312/Scripts/python.exe -m ingestor.cli check-config --require-database
& .venv312/Scripts/python.exe -m ingestor.repository.migrate status
```

check-config validates settings without opening a database connection. Migration
status connects and checks checksums without changing schema or data. Versions
001, 002 and 003 should be present for the XML-field worker. All seven tables are in public. An operator runs
`python -m ingestor.repository.migrate apply` explicitly when new reviewed SQL
is ready. Ordinary worker jobs never run migrations.

Rollback is explicit: `python -m ingestor.repository.migrate rollback --version 002`
moves objects back to supermarket; code expecting public cannot run afterward.
Rollback of 001 deletes catalogs and run state. Do not use rollback to recover a
failed retailer download. Transactional publication preserves the previous
successful catalog when a replacement fails.

## Source pilot and hosted launch

Run `python -m ingestor.cli pilot` locally, or manually run Scraper CI on the
feature branch with source_pilot enabled after ci.yml with workflow_dispatch
exists on main. GitHub does not expose the manual button before that. See [pilot evidence](pilot-results.md).
Pilot success proves source collection, parsing and aggregation, not publication.

After source evidence and credential review, the refresh workflow must be
reviewed/merged to the default branch to activate its daily schedule and normal
manual UI. The schedule targets 01:00 Asia/Jerusalem; later invocations proceed
with a warning reporting their delay. Earlier/duplicate invocations skip. Carrefour stays disabled.

Manual full refresh: open Actions > Supermarket refresh > Run workflow, choose
mode=refresh, leave run_id blank, and click Run workflow. The runner atomically
admits all enabled active chains and immediately starts the normal worker. No
local script, API request, UUID or separate operator token is required. Existing
repository database/CA secrets are used automatically. If another run owns any
requested chain, admission fails without starting collection or changing catalogs.

The optional run_id input is reserved for an existing API-admitted run. When
provided, the worker reads that run's authorized chain list without creating a
second run. API dispatch remains {mode: "refresh", run_id: runId}. Ordinary GitHub
full refresh does not depend on the API's pending integration fixes.

## Inspect and recover

These SQL queries are read-only and can run in Supabase SQL Editor:

```sql
SELECT id, status, origin, created_at, started_at, finished_at, error_code, github_run_id
FROM public.refresh_runs ORDER BY created_at DESC LIMIT 20;

SELECT chain_id, status, attempt_count, successful_branch_count, product_count, error_code
FROM public.refresh_run_chains
WHERE run_id = '<run UUID>'::uuid ORDER BY chain_id;

SELECT id, product_count, catalog_updated_at, source_updated_at, current_run_id
FROM public.chains ORDER BY id;
```

Stale display data alone does not indicate failure: check durable chain outcomes
and source times. A failed chain keeps its last published catalog. Do not delete
lease rows or change run statuses manually. `get_run_status(connection, run_id)`
reconciles expiry before returning status; it can write recovery transitions.
`reconcile_expired(connection)` reconciles abandoned pending/running runs with
control permissions. Healthy leases are preserved; completed chains stay intact.
After reconciliation, admit a fresh run and dispatch its returned UUID.

Pending reservations expire after 30 minutes; worker leases last at most five
minutes with a 30-second heartbeat; runs have a 45-minute deadline. A hard-killed
runner may leave state pending until subsequent admission/status reconciliation.
Retention removes at most 100 terminal runs older than 30 days per successful
cleanup invocation, preserving current publication references and active leases.

## Logs and failure handling

JSON console logging is the initial provider. GitHub retains workflow logs under
the repository's configured Actions policy; there is no centralized log platform,
durable log archive, external alerting or automatic alert delivery yet. Durable
run tables are the operational record, not full application logs. Review failures
in Actions and the SQL queries above. Logs contain counts, static codes and safe
context; credentials, raw XML and product catalogs are excluded.

Application code uses the Logger protocol/facade; provider-specific output lives
behind Transport. A future provider replaces/adds the transport at the composition
root while preserving filtering, redaction, context and bounded flushing.

DATABASE_TLS_VERIFICATION_FAILED: verify the CA certificate and path/secret.
DATABASE_AUTHENTICATION_FAILED: check the configured database credentials.
DATABASE_CONNECTION_TIMEOUT: inspect runner connectivity and database availability.
Source HTTP/roster/parser failures: inspect the static per-chain code and pilot
evidence. Do not weaken TLS, parser validation, timeouts or branch classification
to force a run through. See [database details](database.md).

## XML-field worker rollout

Migration 003 is required by this branch. Apply it with the matching code before
refreshing, then run a full refresh to recover source fields missing from earlier
normalized rows. Never run the older worker after applying 003. The API must
replace its old product SQL/field mappings and own normalization/search derivation.
No production migration is implied by merging documentation.

## Product embedding enrollment and drain

Apply all pending migrations through 015 before running Gemini embedding work.
Migration 007 holds revisions and ready mappings. Migration 008 holds the
backfill cursor. Migration 009 tracks unresolved vector writes. Migration 010
records the settings assigned to each revision. Migration 011 associates the
backfill cursor with its selection and settings.

### Migration 015 cutover and collection recreation

Migration 015 is the one-way Gemini cutover. It truncates
`public.product_embedding_revisions` and resets the backfill cursor by clearing
its chain and item cursor, scope, and completion flag. Catalog products and
prices are intentionally untouched. Its rollback is a no-op because truncated
revision rows cannot be restored; after a forward re-apply, rebuild the queue
with `embeddings-backfill --all`. Ordinary worker jobs and workflows never apply
migrations automatically, so run `python -m ingestor.repository.migrate apply`
explicitly with elevated credentials.

The Zilliz collection must be recreated manually before enrollment. Migration
015 does not alter the collection. The Gemini contract writes a single
FloatVector field named `vector` whose dimension matches `EMBEDDING_DIMENSIONS`
(default 768), with one AUTOINDEX/COSINE index on `vector`. Keep explicit Int64
`primary_key` with Auto ID off and the scalar `country_code` field. Confirm the
scraper's reserved document ID range is available before writing. Use the
[embedding configuration](configuration.md#embedding-services) settings; keep
credentials in the local process environment or GitHub Actions secrets, never
in committed files.

### Enrollment and cursor resume

Use the scraper's Python 3.12 environment from the repository root:

    python -m ingestor.cli embeddings-backfill --all --page-size 1000

Dispatch Supermarket refresh with `mode=embeddings-backfill` to run this same
enrollment command on a hosted runner. Enrollment registers PostgreSQL work for
the whole catalog and does not call Gemini or need `EMBEDDING_API_KEY`. The
name-term path remains a separate explicit mode: `mode=embeddings-backfill-by-name`
with `name_terms` embeds only products matching those whole tokens.

Backfill reads the current catalog, registers pending work, and commits the
keyset cursor with each page. If an invocation is interrupted or reaches a page
limit, rerun the same command; it resumes from the saved cursor until it reports
completion. A change in selection or embedding settings starts at the beginning.
Use `--restart` to start a fresh pass with the same settings. A normal rerun
skips unchanged revisions. Backfill applies `EMBEDDING_MODEL`,
`EMBEDDING_DIMENSIONS`, `EMBEDDING_PRODUCT_FIELDS`, and `EMBEDDING_REVISION` to
the selected products. For local `embeddings-backfill`, a blank
`EMBEDDING_BACKFILL_NAME_TERMS` selects the whole catalog and a comma-separated
list selects any matching whole name token; hosted enrollment leaves it unset.
Publication uses the same chain lock and reconciliation as backfill, so chain
replacements remain the source of truth for additions, changes, and removals.

### Separate drain and throttling

Enrollment and embedding are separate invocations. After enrollment, process the
queue with a separate drain:

    python -m ingestor.cli embeddings-drain --all-due --time-budget-seconds 10200

Dispatch Supermarket refresh with `mode=embeddings-drain` to run that drain on a
hosted runner. The scheduled and manual refresh workflows also run the same
separate drain job after publication. Normal operation uses
`EMBEDDING_CONCURRENCY=1` and `EMBEDDING_BATCH_SIZE=100`. The one-time catalog
rebuild may set `EMBEDDING_CONCURRENCY=4` only for that drain, then immediately
return it to 1.

After an HTTP 429 response, the drain steps concurrency down by one per backoff
(minimum 1) and batch size down by five (minimum 1), waits using Retry-After or
an exponential delay, and allows at most 3 backoffs within the remaining time
budget. If the limit is reached, the drain stops and can be resumed later with
`EMBEDDING_CONCURRENCY=1`. Other transient failures defer affected claims with
backoff and jitter.

### Steady-state refresh

After the initial enrollment and drain, steady-state operation needs no manual
backfill. Each daily refresh publishes catalog changes and registers due
embedding work under the same contract; the separate refresh-workflow drain job
processes it with the 10,200-second time budget. A price-only refresh keeps the
document ID, current revision and work status. A refresh that changes text
allocates a fresh ID under the product's current contract. Run a new backfill
only when intentionally changing embedding settings or rebuilding the queue.

Each backfill summary gives scanned, eligible, registered, and skipped totals
for that invocation. Skipped includes ineligible products and unchanged work.
Pending, ready, failed, and superseded are snapshot counts from PostgreSQL.
A successful drain logs claimed and ready counts, and any retries, permanent
input errors, or superseded claims that lost their fence. Document resolution
uses public.ready_product_embeddings. Failed input becomes eligible for fresh
work when the product's embedding input changes.

Embedding writes use a PostgreSQL lock for each document ID across the remote
request. Use a direct database connection or a session pooler. A timed-out
write keeps its unresolved marker, even if a later retry succeeds. Before
enabling retirement cleanup, stop older embedding writers and confirm their
outstanding requests have settled. Keep each PostgreSQL revision queue paired
with its original Zilliz collection.

The drain attempts retired vector deletion twice before embedding and retries
remaining failures once afterward. It keeps any unconfirmed deletion in
PostgreSQL for a later run. The final summary includes the count of retired rows
with unresolved writes. For writer rollback, pause drains and consumption of
ready mappings, then revert the writer while preserving the embedding tables and
sequence. Run a fresh backfill with the embedding-aware writer before resuming
use of ready mappings. Migration 015 rollback remains a no-op as described
above; coordinate other migration rollback with database and collection state
under the same retention rules.

### Local backfill by product name

From the repository root in PowerShell, preview the current matches with the
scraper's Python 3.12 environment and configured database:

```powershell
$embeddingTerms = 'מים,ביצה,ביצים,קמח,סוכר,מלח,שמרים,שמן,וניל,שוקולד,קקאו,חמאה'
& .venv312/Scripts/python.exe -m ingestor.cli embeddings-backfill-by-name --name-terms $embeddingTerms --dry-run
```

After checking the counts, run the same command without `--dry-run` to process
all matches. Configure `EMBEDDING_API_KEY`, `ZILLIZ_URI`, `ZILLIZ_TOKEN`, and
`ZILLIZ_COLLECTION` in the local environment for the write run. Keep the
local process running until the summary reports `complete=true`.

The filter matches any listed whole token using the catalog's product-name
tokenizer. For example, `סוכר חום` matches `סוכר`. Each page registers
and claims only matching revisions, and each product gets the single named
`vector`. Rerun with the same terms after an interruption or a provider
retry delay. Completed revisions are reused, and outstanding leases become
claimable when they expire. Unrelated work stays outside the command's drain,
and the full-catalog backfill cursor is independent.

### Hosted pilot

Run an authorized pilot on the actual hosted runner against the recreated
collection before a bulk enrollment or enabling automatic drains. Before writing,
confirm explicit INT64 primary_key with Auto ID off, the single FloatVector field
named `vector` with dimension `EMBEDDING_DIMENSIONS` (default 768), the scalar
`country_code` field, and one AUTOINDEX/COSINE index on `vector`. Confirm the
scraper's ID range is reserved. Capture the ready
mapping count, existing Zilliz storage, and row count at baseline.

Pause other drainers during the measurement. Dispatch the refresh workflow in
`embeddings-pilot` mode on the embedding branch with an empty revision queue.
It selects eligible products from one page of up to 64 catalog rows containing
two distinct product keys with the same formatted passage. The hosted drain
claims only these document IDs. If the time budget interrupts the pilot, resume
only for the remaining pilot work after confirming the queue contains only
that cohort. A second pilot dispatch requires an empty revision queue.
Confirm the two products have different ready IDs and one `vector` per
document, without logging the passages or vectors.

Record elapsed time, the increase in distinct ready documents, retry and failed
counts, superseded rows, and storage before and after. Divide the number of
new ready documents by elapsed minutes. Compare the storage change and
throughput against the current eligible catalog count. The raw float32 vector
payload is `4 * EMBEDDING_DIMENSIONS` bytes per product (3,072 bytes at 768
dimensions). Allow additional capacity for indexes,
metadata, and superseded rows. Record measurements in the
[pilot evidence](pilot-results.md#embedding-ingestion) before authorizing bulk
draining.

Use the [Zilliz cluster storage metric](https://docs.zilliz.com/docs/metrics-alerts-reference)
for physical storage. Use a strong count query for entity counts because
collection statistics may lag. If other collections share the cluster, record
whether their writes could affect the storage delta.
