# Controlled pilot evidence

## Procedure

The `pilot` command runs PublishedProvider, complete roster/catalog discovery,
full secure XML parsing, the existing three-branch sampling/replacement policy,
and aggregation. It does not create database connections, admit refresh runs,
publish products, or save raw catalogs. All nine active chains are selected by
default; Carrefour remains excluded. Logs contain counts and static
failure codes. A partial/failed pilot exits 1; all chains must produce publishable
aggregates to exit 0. The global execution budget is 45 minutes by default;
individual request/size limits remain unchanged.

Local execution from the repository root:

```powershell
& .venv312/Scripts/python.exe -m ingestor.cli pilot
```

Hosted execution requires ci.yml with workflow_dispatch to exist on the default
branch first. Then manually dispatch Scraper CI on the feature branch with
`source_pilot=true`. The source job runs only after verification succeeds and
receives no database secrets. Push/PR verification never accesses retailer sources.
Refresh workflow also supports `mode=pilot` once registered on the default branch.

Inspect `pilot.chain_completed`, `pilot.chain_failed` and `pilot.finished` JSON
events. Linux reports process peak RSS in bytes; the final event reports elapsed
milliseconds and coverage. No artifact contains raw product data. Workflow runtime
and RSS are evidence for this source-only process, not a completed publication or
database capacity measurement.

## Evidence status

- Local unit suite: 357 passed after pilot implementation.
- Existing public-schema integration coverage: 117 cases, including preserved
  data on 001→002 upgrade, permission boundaries, concurrency and rollback.
- Supabase migrations 001/002 applied and verified using the supplied CA and
  direct DATABASE_URL. No products have been published by the pilot.
- [Hosted CI run 41243414714](https://github.com/osherz80/Scrapy/actions/runs/41243414714)
  passed on cdaa7ea: 474 tests in 12.78 seconds, Ruff/actionlint, distribution
  builds and disposable PostgreSQL cleanup. The source-pilot job was skipped as
  intended on push; manual source execution remains pending.
- Read-only Supabase baseline (2026-10-31): database 11,245,235 bytes; seven
  scraper tables/indexes 180,224 bytes; products 0; runs 0. This is an empty-schema
  baseline, not a populated capacity estimate. Current connection can create roles;
  least-privilege worker LOGIN remains required for launch.
- Hosted source pilot and production publication/capacity evidence remain pending.
  CLI dispatch was rejected with HTTP 401; operator can manually run Scraper CI
  on feature/scraper-foundation with source_pilot enabled after ci.yml is
  registered on main. The missing default-branch workflow currently blocks the UI.

## Embedding ingestion

The local suite exercises a disposable PostgreSQL catalog with HTTP stubs for
NVIDIA and Zilliz. It covers duplicate text across chains, both vector lengths,
outages and retries, stale leases and revisions, and concurrent catalog
publication during backfill.

On 2026-12-05, the live Zilliz collection passed the scraper's metadata
checks. It has an explicit INT64 primary key with Auto ID disabled and
FLOAT_VECTOR fields of 2,048 and 768 dimensions, each with an AUTOINDEX index
using COSINE similarity. Collection statistics reported zero rows at the
time of the check. Confirm exclusive use of the scraper ID range before any
writer is enabled.

On 2026-12-05, production migrations 006, 007, and 008 were applied and the
ledger verified versions 001 through 008. The operator confirmed that the
scraper has exclusive use of Zilliz IDs from 2^52 through 2^53−1. The
repository's Actions settings include NVIDIA_NIM_KEY and all three Zilliz
settings.

A bounded read-only catalog count on 2026-12-05 found 125,257 eligible rows
out of 125,257 current products. The two float32 vectors would total about
1.41 GB of raw payload for that snapshot. The hosted storage measurement
will also include indexes, metadata and any superseded documents.

The [hosted workflow](https://github.com/ScrapyInc/Scrapy-Scraper/actions/runs/47546749248)
passed on 2026-12-05. It enrolled 64 products and claimed only those document
IDs. [Hosted CI](https://github.com/ScrapyInc/Scrapy-Scraper/actions/runs/47546740816)
also passed all 553 tests and built the distribution.

| Hosted pilot measure | Observed |
|---|---|
| Eligible products selected | 64 |
| Distinct ready documents and elapsed time | 64 in 72.01 seconds |
| Ready documents per minute | 53.33 |
| Retry and permanent failure counts | 0 retries, 0 permanent failures |
| Duplicate-passage products have separate ready IDs | Both IDs resolved to separate products. Strong reads returned both vector dimensions for each document. |
| Zilliz entity count | 0 before, 64 afterward via a strong query over the reserved ID range. Collection stats still reported 0 immediately after the run. |
| Zilliz physical storage | The cluster's `STORAGE_USE` metric reported 0 GB before and after this sample. A physical storage delta attributable to the pilot remains unverified. |
| Raw float32 vector payload | 720,896 bytes for 64 products |
| Superseded document count | 0 |
| Eligible catalog count at preflight | 125,257 |
| Full-run duration | About 39.1 hours at the observed drain rate, excluding backfill enrollment and any interruptions. |
| Full-run raw float32 vector payload | 1,410,894,848 bytes (about 1.41 GB). |

The storage estimate excludes indexes, metadata, and superseded rows. Keep the
attributable physical storage measurement open before a bulk run.
