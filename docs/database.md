# Ingestion database

The versioned scripts live under `db/migrations/` with paired destructive rollback
scripts under `db/rollback/`. Run administration commands from a repository
checkout containing the same SQL assets as the application version. Installing
the Python wheel alone does not install the repository's SQL assets.

## Scope and permissions

The `public` schema contains chains, current products, runs,
per-chain run outcomes, leases and daily claims. There is no price-history or raw
catalog table. Ten chain IDs are seeded; Carrefour starts disabled and migration
006 enables Shufersal after its local production pilot.
Transactional publication, run recovery and retention are implemented repository
libraries. CLI worker wiring and actual hosted operation remain separate tasks.

Three NOLOGIN permission groups isolate services:

| Role | Access |
|---|---|
| supermarket_search | Read chains and current products only |
| supermarket_control | Read chains; read/write run coordination tables; no product access |
| supermarket_ingestor | Read/write products and coordination; update only publication columns of chains |

Runtime roles cannot create schema objects, create roles, truncate products,
change the chain registry/enabled flags, or read migration history. They are not
superusers and have no CREATEDB/CREATEROLE/REPLICATION/BYPASSRLS attributes or
inherited external memberships. Existing unsafe roles with these application
names cause migration failure instead of being silently altered.

An administrator must separately provision each actual LOGIN with only the
appropriate group membership and set its password using the hosting platform or
an interactive administration tool. No password is embedded in migration files.
The existing DATABASE_URL can be used for setup when its user has schema/role
administration permissions. A separate MIGRATION_DATABASE_URL is optional if
credentials are split later. For production operation, the daily worker should
use an ingestion-only login rather than administrator permissions.

PUBLIC access to scraper tables/functions is revoked; public schema usage is
retained. Existing `anon`/`authenticated`
grants are explicitly revoked when those Supabase roles exist. Do not expose these
tables through the browser Data API. RLS is not used as a substitute for
table and role privileges. Administrative/service secrets remain server-side.

Current publication references protect their run records from deletion. Retention
must preserve active leases/current catalogs and prune only unreferenced old runs.
The scheduler date claim is unique. Database constraints enforce exact product
identity, 1..3 samples, valid statuses and bounded operational JSON. XML item
values are text and are not constrained as normalized prices/package pairs. Parameterized repositories must still enforce transitions,
admission, ownership and fencing; those rules are not fully enforced by DDL.

## Explicit administration

Use the existing `DATABASE_URL` through the launching process or secret injection.
An optional nonempty `MIGRATION_DATABASE_URL` overrides it; no additional variable
is required for setup. CLI launches automatically load the scraper-root `.env`
without interpolation; process variables take precedence. Explicitly injected
environment mappings bypass file loading. Credentials
are not accepted as command arguments or emitted in logs. The administrator needs
permission to create the public schema, objects and permission roles.

Remote connections enforce `verify-full`. When the system trust store does not
trust the database CA, download the certificate from Supabase Database Settings
→ SSL Configuration and save it as `certs/supabase-ca.crt`. Set
`DATABASE_SSLROOTCERT=certs/supabase-ca.crt` in the root `.env` or process.
The file must exist inside this project; it is used by both migration and worker
connections. No TLS verification is disabled. See [Supabase SSL guidance](https://supabase.com/docs/guides/database/connecting-to-postgres#ssl).

Migration failures classify TLS verification, authentication, DNS and timeout
errors using fixed diagnostic messages; raw driver text and credentials stay
redacted. `DATABASE_TLS_VERIFICATION_FAILED` means the CA trust/verification
needs attention. No migration SQL runs when connection establishment fails.

```powershell
& .venv312/Scripts/python.exe -m ingestor.repository.migrate status
& .venv312/Scripts/python.exe -m ingestor.repository.migrate apply
```

Status is read-only and does not bootstrap an empty database. Apply obtains a
database-scoped transaction advisory lock, validates migration history, then
applies all pending scripts and ledger updates in one transaction. Forward and
rollback checksums are stored; edited applied scripts, unknown history or missing
earlier versions fail closed. Line endings are normalized for Windows/Linux
checksum parity. Lock wait is bounded at 5 seconds and statements at 120 seconds;
these are small initial schema migrations, not an online-index build framework.

Remote connections force `sslmode=verify-full` and `sslrootcert=system`; the
connection timeout is 10 seconds. Default libpq password-file lookup is disabled
using a project-local nonexisting passfile path, and service/file-backed URL
options are rejected. PGSERVICE configuration is not supported. The sole
unencrypted exception is an explicit loopback database named `ingestor_test...`.
Actual Supabase TLS/certificate compatibility has not yet been verified; a trust
failure must be resolved rather than disabling verification.

Explicit rollback targets only the latest applied version:

```powershell
& .venv312/Scripts/python.exe -m ingestor.repository.migrate rollback --version 001
```

Rollback 001 removes all six domain tables and their data. It deliberately retains
the empty migration ledger/schema and cluster-wide NOLOGIN groups, which may be
used by other databases. Any LOGIN credentials/memberships are not deleted. This
is an operator-invoked destructive recovery action, not an automatic failure path.
Failed migration SQL rolls back automatically and leaves no partial batch state.

Commands exit 0 on success or 2 with a sanitized JSON error code on failure.
Help opens no connection. Migration SQL and driver exception messages are never
dumped in logs.

## Run admission library

`repository.admission.admit_run` accepts a dedicated idle autocommit connection
and an explicit tuple of authorized chain IDs. It validates registry/enabled
state, takes transaction advisory locks in canonical chain order, and commits
the PENDING run, per-chain records and 30-minute reservations together. A conflict
rolls back the complete request. Disjoint admitted runs can coexist; control-role
credentials suffice. Deferred chains remain unavailable even if enabled manually.

`record_dispatch` records ACKNOWLEDGED, UNCERTAIN or REJECTED delivery outcomes.
Uncertainty retains the original reservation without extending its expiry;
definitive rejection fails pending records and releases only that run's leases.
Updates lock the run row and ignore claimed/terminal/scheduled runs and stale
notifications. The worker claim must use the same run-row lock. These functions
do not send HTTP requests, read environment files or expose backend endpoints.

Admission reconciles abandoned overlapping runs in the same transaction before
new reservation. A conflicting admission rolls back that recovery as well as its
new reservations. Do not treat this library alone as an operational refresh service.

## Worker ownership library

`repository.ownership.claim_run` locks a PENDING run and its ordered leases, checks
the complete authorized set and current database time, then records the GitHub
execution ID (`run_id` or `run_id:attempt`) and a new random fencing token. A
duplicate/terminal/unknown delivery returns no ownership. A missing/expired lease
fails without changing the run. Claim resolves manual dispatch uncertainty;
scheduled runs retain NOT_REQUIRED. Dispatch rejection and claim use the same
run-row lock, so only one can succeed.

`heartbeat` locks the run before ordered leases and renews every unfinished chain
atomically, validating token, expiry and deadline. Completed chains are excluded;
missing/expired/mismatched leases prevent all renewal. Defaults are 300-second
leases and a 2,700-second job deadline. Tests can shorten these values; extending
past the spec's five-minute TTL/45-minute maximum is rejected. The deadline also
caps each renewed lease. Old ownership cannot renew a later run's reservation.

`runs.ownership.LeaseGuard` performs an initial renewal, then runs a dedicated
heartbeat thread every 30 seconds. Its check fails after renewal errors, local
monotonic deadline or shutdown. Shutdown waits at most five seconds. The worker
must provide a separate connection with bounded I/O for renewal, call the guard
before more work, cancel/close in-flight work at teardown, and still verify the
token in the publication transaction. Python threads cannot forcibly cancel
blocked I/O. Worker composition is implemented with injected factories; the
standard CLI now selects the locally verified publisher factory and direct
DATABASE_URL sessions. Hosted validation remains separate.

## Atomic chain publication

`repository.publication.publish_collection` consumes one immutable
`ChainCollection` and its `RunOwnership`, using a dedicated idle autocommit
connection. It validates distinct attempts/successes, counters, exact chain
identity, aware catalog source dates and source-text XML fields. It stages only
that chain's parameter rows in memory; no raw files, database staging tables or
additional TEMP/schema privileges are needed.

The transaction locks the run, run-chain outcome and chain lease, verifies the
fencing token/run/expiry/deadline, deletes the prior chain catalog, inserts all
replacement rows, and updates chain metadata and the successful outcome. Exact
string codes and selected XML field values are preserved. Absent products
are removed. A stale source date remains stale; ingestion time is separate.
After writes, the transaction checks current database time against the locked
lease again, then releases that chain's reservation. Expiry during a long insert
batch causes full rollback. Other chains are not replaced or released.

Zero successful branches or no surviving products records a failed chain with
NO_SUCCESSFUL_BRANCHES/NO_PUBLISHABLE_PRODUCTS and releases its reservation while
preserving existing products and chain publication metadata. Operational branch
metadata contains only bounded subchain/store IDs and success flags, including
failed attempts; no observed prices or raw payloads are retained.

Any SQL/constraint/ownership failure rolls back products, metadata, outcome and
lease changes. Repeating an already committed chain is rejected, protecting a
successful publication after an uncertain caller response. Per-chain success or
failure does not finalize the whole run; the recovery library handles that step.
Durations, product counts and source age are logged through the existing facade;
driver error messages and product values are not logged.

Real PostgreSQL tests inject failures after deletion and during metadata update,
expire a lease inside insertion, and prove stale-owner rejection after a later
admission. A paused writer demonstrates complete old-catalog visibility until
commit, then complete new data/metadata; a REPEATABLE READ reader keeps its old
snapshot across that commit. This verifies repository transactions, not an API
search implementation or a live Supabase refresh.

## Recovery, status and retention

`repository.recovery.get_run_status` reconciles the requested run before returning
an immutable run/per-chain summary, including GitHub execution correlation, counts,
source dates and static error codes. It works with the control role and never
reads product contents. `reconcile_expired` sweeps pending/running records;
admission uses the same recovery logic for overlapping runs inside its transaction.

Recovery locks runs in UUID order and each run before its ordered leases. It
does not acquire admission advisory locks. After locking, it checks current DB
time: pending dispatch has 30 minutes, a worker has 45 minutes, and each running
lease has its own five-minute expiry. A missing/inconsistent lease also means
lost ownership. All unfinished chains of that worker fail together and its
reservations are released. Successful chain records and published products are
preserved. Final outcome is SUCCEEDED, FAILED or PARTIAL_FAILED according to the
committed chain outcomes. A worker killed after its last publication is finalized
without undoing that publication. Recovery is idempotent.

`finish_run` finalizes completed outcomes. With `abort=True`, it fails only
unfinished chains as WORKER_ABORTED, after checking the complete remaining token
set under lock. It may release its own expired reservations; missing/reassigned
ownership requires independent recovery. Retrying terminal teardown is harmless.

`prune_runs` deletes at most 100 terminal records per transaction whose completion
is older than 30 days. It excludes active runs and any run referenced by a lease,
current chain pointer or product. Per-chain outcomes and date claims cascade with
an eligible old run. Products are never deleted by retention. Locked candidates
are skipped, and repeat calls drain a larger eligible backlog. This maintenance
requires ingestor permissions because it verifies product references.

Real PostgreSQL tests cover pending/running expiry, partial publication recovery,
status/admission reconciliation, job deadlines, missing ownership, concurrent
re-admission, recovery rollback with admission conflict, teardown ownership,
current/active reference retention and the 100-record bound. These are repository
functions; status endpoints still need external wiring. Scheduled admission now
claims the local date and all active-chain leases in one transaction before
executing the worker. Conflicts create a failed scheduled run with no partial
reservations; duplicates return the existing daily claim without re-collection.
The worker runs one bounded retention pass after finalization; maintenance failure
is logged without undoing the run. Supabase has not been accessed.

## Worker composition

`runs.worker.run_worker` takes explicit connection/provider factories and settings.
It validates identity/timing before opening connections, atomically claims the
run, reads authorized chain IDs from that claim, and opens a separate renewal
connection. Each chain gets an actual start timestamp under locked ownership,
then listing, sampling, parsing, reconciliation and fenced publication. No chain
list, credentials or arbitrary source URLs are accepted as workflow arguments.

Listing/factory errors are recorded as failed chain outcomes with static error
codes; their branch counters remain zero when no complete collection result is
available. Normal branch failures retain collection attempt counts. A later chain
still runs after an ordinary source failure. Ownership errors propagate through
the collection boundary immediately. Publication/DB failures stop the run.

On cancellation, interruption, deadline or fatal failure, providers close and
connection contexts unwind. Teardown opens a fresh connection and fails only
unfinished chains still owned by that token; otherwise lease recovery is required.
Published chains are preserved. Cleanup and retention errors are logged safely.
Successful teardown is idempotent. The factories must enforce bounded I/O; the
worker checks cancellation/deadlines between operations and cannot forcibly kill
an arbitrary blocked provider call.

The CLI's Python API permits explicit factory injection for integration tests,
uses GitHub execution correlation, and installs/restores a cooperative SIGTERM
handler on the main thread. Command-line refresh selects the bounded publisher
adapter and a direct-session factory from the existing DATABASE_URL. Real
PostgreSQL tests cover complete fixture refresh, partial source
failure, duplicate delivery, heartbeat SQL failure, cancellation, deadlines,
publication failure, keyboard interruption and signal restoration. This is not
evidence of live publisher roster correctness or hosted connectivity.

The shared connection policy is also used by migration administration, retaining
its optional migration-only credential override. Workers always use DATABASE_URL.
Remote sessions force certificate/hostname verification against system roots,
10-second connect timeout, and project-local disabled password-file lookup.
Connection-target overrides and file-backed service/certificate URL options are
rejected. Only explicit loopback ingestor_test databases permit unencrypted tests.

Worker sessions set 15-second statement/idle-transaction and five-second lock
timeouts, plus TCP keepalive idle/interval/count 10/5/3 and a 15,000-ms TCP user
timeout. Socket controls depend on platform support and are not a substitute for
the hosted hard timeout; see [libpq connection options](https://www.postgresql.org/docs/18/libpq-connect.html).
No connection helper reads `.env` or introduces a second required database URL.

## Verification

`python -m pytest` or the explicit `services/ingestor/tests/unit` path runs offline
tests by default. For the full suite, explicitly provide `TEST_DATABASE_URL` for
a disposable administrative database named `ingestor_test...`, then run:

```powershell
& .venv312/Scripts/python.exe -m pytest services/ingestor/tests --basetemp=Temp/pytest
```

Integration tests never fall back to DATABASE_URL and fail if the test URL is
missing or the database name is outside the test prefix. Schema tests roll back
their transactions. Migration tests create uniquely named test databases and
remove only those databases in cleanup. The test administrator needs CREATEDB
and CREATEROLE; use an isolated local cluster or dedicated disposable instance.
Do not designate production as a test target.

Local verification used the already installed PostgreSQL 18.3, a new loopback
cluster at port 55439, and data/logs exclusively under root `Temp/pg-test/`.
No Docker images, system database service, Supabase database or real source data
were used. Runtime-role grants, numeric/identity constraints, anonymous defaults,
checksum drift, rollback/reapply, failed-batch rollback, CLI operations and two
concurrent migration runners were tested against real PostgreSQL.

For capacity measurement on the designated environment, inspect table totals
(including each table's indexes/TOAST) without counting indexes twice:

```sql
SELECT c.relname, pg_total_relation_size(c.oid) AS bytes
FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = 'public' AND c.relkind = 'r'
ORDER BY bytes DESC;
```

This query is an operator tool; empty local table sizes are not free-tier capacity
evidence for full production catalogs.

The temporary server is stopped after verification. Files remain subject to the
previously recorded cleanup-policy rejection. Production setup still needs an
explicit administrator process environment and a reviewed apply; worker LOGIN
provisioning and actual hosted TLS verification remain launch gates.

References: [PostgreSQL privileges](https://www.postgresql.org/docs/18/ddl-priv.html),
[Psycopg transaction contexts](https://github.com/psycopg/psycopg/blob/master/docs/basic/transactions.rst).


## XML storage revision: migration 003

Migration 003 supersedes the older normalized product descriptions above. The
current product contract is defined in SPEC section 7 and catalog-validation.md:
ItemName->item_name, ManufactureName->manufacture_name, Quantity->quantity,
UnitQty->unit_qty, ItemPrice->item_price, plus every other XML field. Source
values are text. Missing fields are NULL and explicit empties are ''. Only
ItemPrice is averaged; optional product values are not filtered/normalized.
xml_fields preserves additional named retailer values. Operational sample_count,
chain/run IDs, selected branch identity and ingestion time remain.

Product compatibility_metadata/source_updated_at/newest_source_updated_at and
normalized package/name/search fields no longer exist. Chain/run operational
watermarks remain unchanged. The search/control API must be updated for this
breaking storage contract before it can query the new schema.

Run migration 003 only with the matching worker version. Existing rows retain
known mapped values but previously discarded source fields require a refresh.
The table is copied transactionally before replacing it; allow temporary storage
headroom. Existing role boundaries are re-established, including explicit revokes
for Supabase anon/authenticated default grants. No production migration was run
as part of developing this revision.

Legacy item_price_updated_at values are retained as their existing database text
in price_update_time during migration. Their original XML lexical form cannot be
reconstructed; a refresh replaces them with the exact XML text.


## Token-only search correction: migration 004

Remove exactly item_nm and xml_fields. Restore name_tokens text[] and its GIN
index, backfilling existing rows with the established tokenizer rules. No
normalized_name column is added and item_name is never overwritten. New refreshes
calculate only name_tokens alongside source values. The Unicode-neutral ICU
collation und-x-icu is used for the SQL backfill; parity fixtures cover Unicode
case handling, whitespace, punctuation and decimal points.

## Canonical XML columns: migration 005

Remove manufacturer_name and bls_weighted. Merge price_update_date into
price_update_time and remove the duplicate date column. Before dropping aliases,
copy their values only where the canonical manufacture_name/b_is_weighted/
price_update_time value is NULL. Existing canonical values (including empty
strings) win. Parser aliases use the same canonical names without transforming
values. Original item_name, name_tokens and all other columns are unchanged.

## Product embedding work

Migration 007 stores product revisions, retries and leases in PostgreSQL.
Consumers can resolve a vector document through `public.ready_product_embeddings`,
which exposes the current ready document ID and its catalog product key.
Product queries retain the existing row layout. The search role can read the
mapping, and the ingestor role owns work updates.

Migration 009 gives the ingestor role access to a function that removes one
retired revision by document ID. Call it after confirming deletion in Zilliz.
Current revisions and revisions with an unresolved vector write remain in
PostgreSQL. The migration rollback checks for unresolved writes before removing
the tracking column.

The scraper allocates positive INT64 document IDs from 2^52 through 2^53−1 so
clients can represent every ID exactly. Before enabling writes, verify this
range is reserved for this scraper in the existing Zilliz collection. Reverting
the writer preserves the ID sequence. Rolling back migration 007 drops the
queue, mapping and sequence, so coordinate any later reapply with the existing
Zilliz documents under the collection's retention rules.

Migration 010 records the embedding contract on each revision. A null contract
means the original settings, including for rows created before the migration.
Routine publication preserves the contract of a current revision and uses the
original contract for newly enrolled products. The worker checks the stored
fingerprint and uses the revision's model when calling NVIDIA. Rollback refuses
to discard custom contracts while any revision still uses one.

## Catalog market expansion

Migration 012 adds nullable `country_code` columns to `public.chains` and
`public.products`. It assigns `IL` to the ten verified Israeli chain IDs,
including deferred Carrefour. The original three columns of
`public.ready_product_embeddings` retain their order, with the current product's
`country_code` appended. Existing writers can omit the new column during rollout.

Before applying the migration, compare existing chain IDs with the explicit list
in migration 012. Unmapped chains abort the migration. The PostgreSQL exception
detail contains the affected chain IDs and product counts. The migration CLI
continues to redact raw PostgreSQL error details.

After expansion, run `db/backfill/catalog_country_batch.sql` as an administrator
in an autocommit SQL session. Repeat until it reports zero tagged rows. Each
execution commits up to 5,000 rows, skips rows locked by refreshes, and copies
country only from the chain record. Retry skipped rows and sweep again once old
writers have stopped. Use this check before considering the backfill complete.

```sql
SELECT chain.id, count(product.item_code) AS affected_products
FROM public.chains AS chain
LEFT JOIN public.products AS product ON product.chain_id = chain.id
WHERE chain.country_code IS NULL
   OR (product.item_code IS NOT NULL AND product.country_code IS DISTINCT FROM chain.country_code)
GROUP BY chain.id;
```

The expansion rollback restores the original ready view and removes the country
columns. Roll back dependent readers and writers before running it.

Migration 013 validates requested refresh chains against `public.chains`. A new
market requires a distinct registered chain ID, an enabled chain row, and a
configured feed and provider binding. The publisher compares the resolved feed
country with the persisted chain country inside the publication transaction. It
aborts before replacing products if the two disagree. Rolling back migration 013
requires all retained refresh runs to use the legacy chain IDs.

Apply the schema through migration 013, deploy the country-writing scraper, and
complete the batched backfill before applying migration 014. The migration
runner applies every pending file, so use the commit ending at migration 013 for
the expansion release. After older writers stop, migration 014 fills any
remaining null product countries from their chain and aborts with per-chain
counts when it finds conflicts. It then requires both columns and enforces
chain/country agreement with a foreign key. Its rollback removes the new
constraints and retains stored country values.

## Country-aware vector rollout

The embedding worker expects an explicit filterable `country_code` VarChar
field with room for two letters, the existing explicit Int64 `primary_key`,
and the existing COSINE indexes on `vector2048` and `vector768`. The worker
copies country from PostgreSQL and writes it with both vectors under its
document lease. The field is metadata and stays outside the embedding input.

For an approved rollout, pause older embedding writers and let outstanding
requests settle. Expand the existing collection with a nullable scalar
`country_code` on a cluster that supports in-place schema expansion and
partial updates. Confirm the collection and PostgreSQL revision queue are
paired. If the collection cannot support this operation, use a reviewed
collection migration that copies both stored vectors and their explicit
document IDs before switching the reader. [Zilliz schema expansion](https://docs.zilliz.com/docs/add-fields-to-an-existing-collection) ·
[Zilliz partial upsert](https://docs.zilliz.com/reference/restful/upsert-v2)

After PostgreSQL country enforcement, point `DATABASE_URL`, `ZILLIZ_URI`,
`ZILLIZ_TOKEN`, and `ZILLIZ_COLLECTION` at the paired deployment. Use a direct
or session-pooled PostgreSQL connection with the ingestor role. The commands
use only PostgreSQL and Zilliz. For example, run a bounded page and resume
at the last logged `next_after` until `complete` is true.

```sh
python -m ingestor.cli embeddings-retag-country --page-size 100 --pages 2
python -m ingestor.cli embeddings-retag-country --page-size 100 --pages 2 --after 4503599627370595
python -m ingestor.cli embeddings-audit-country
```

The retag command visits only current ready IDs. It takes the existing
document lock and rechecks SQL readiness before writing. A strong read
checks the original dimensions, a partial upsert touches the scalar field,
and a second strong read compares both saved vectors and the new tag. An
ambiguous write retains the retirement fence until the outcome is settled. A failed
page can be replayed from its starting cursor. A newer revision uses a fresh
ID and the country-aware worker supplies its tag. Use a second pass from
`--after 0` to cover any lower IDs that became ready during the initial pass.

The audit has no write permissions requirement in Zilliz. It pairs SQL IDs
with strongly read vector tags, compares per-country and total collection
counts, and exits nonzero on a mismatch. The collection used as the binding
must contain only the current ready membership by the time the audit passes.
Drain retired-vector cleanup first and investigate unresolved writes before
handling them. Pause refreshes, embedding drains and other writers for the
final audit so that the SQL and Zilliz reads see a stable membership. The
report includes pending and failed revisions and separately counts products
without a current revision, split by whether they have a title or description.

### Search API handoff

Use market identity manifest version 1. Query products and
`ready_product_embeddings` by `country_code`. Apply the same country filter
to the Zilliz search before its result limit for either vector field, then
resolve results through the scoped SQL ready view. Confirm the search role can
read the view and that the API collection credential can search the nominated
collection. Record the collection name, manifest version, scoped reader
permissions, and final country audit output with the deployment evidence.
[Market identity manifest](../contracts/fixtures/market-identities.json) ·
[Zilliz filtered search](https://docs.zilliz.com/docs/filtered-search)

For rollback, disable the affected market in the reader and pause writers
before rebinding. Re-enable the market only after restoring and verifying a
country-scoped reader against the matching database and collection. Preserve
the revision ID sequence and stored vector values. If reverting to an older
catalog writer, roll back migration 014 before that writer resumes. Apply the
rollback rules above for earlier SQL migrations if needed.

Local verification used disposable PostgreSQL and mocked Zilliz responses.
Live filtered retrieval on the deployed cluster and API binding verification
remain unverified.
