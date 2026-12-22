# Scraper configuration

Run commands from the scraper repository with Python 3.12.16. Install locked
dependencies using the README setup procedure. CLI and migration entry points
load only the scraper-root `.env`; exported process variables override its values.
No parent-folder search, variable interpolation, or credential logging occurs.
Explicitly injected test mappings bypass file loading. Integration tests require
an exported TEST_DATABASE_URL for an isolated ingestor_test-prefixed database;
they never fall back to DATABASE_URL.

| Setting | Requirement/default |
|---|---|
| DATABASE_URL | Direct Postgres URL; required for refresh/scheduled and administration |
| DATABASE_SSLROOTCERT | Project-local CA file; system trust when absent |
| ENABLED_CHAINS | Nine active chains; deferred Carrefour excluded |
| PROVIDER_TIMEOUT_SECONDS | 60 seconds per request |
| PROVIDER_MAX_DECOMPRESSED_BYTES | 100000000 bytes |
| REFRESH_STALE_HOURS | 48 hours |
| RUN_LEASE_SECONDS | 300 seconds maximum |
| HEARTBEAT_SECONDS | 30 seconds; must be below lease TTL |
| RUN_TIMEOUT_MINUTES | 45 minutes maximum |
| GITHUB_RUN_ID / GITHUB_RUN_ATTEMPT | Execution correlation; GitHub provides these |
| LOG_PROVIDER / LOG_LEVEL | console / info |
| LOG_ENV / APP_VERSION | Environment label / deployed commit or release identifier |

Keep `DATABASE_SSLROOTCERT=certs/supabase-ca.crt` in local `.env` or the launching
process. Remote connections verify the server certificate and hostname. Local
test SSL exemptions apply only to loopback ingestor_test databases.

GitHub Actions requires repository secrets DATABASE_URL and DATABASE_CA_CERT.
The latter contains the complete PEM certificate. Database-connected steps write it to
Temp/database-ca.crt, validates the format and removes it on exit. Its path is
set automatically. Neither secret is passed to CI verification or source pilots.

The daily worker should use a LOGIN with only supermarket_ingestor group
membership. Admission/recovery use supermarket_control; consumers use
supermarket_search. Migration administration needs separate elevated credentials
when the worker URL is restricted. LOGIN passwords must be set through the
platform or an interactive administration tool; no password belongs in SQL files.
All application tables live in public; these role names are permission groups,
not separate schemas. Browser roles have no grants on scraper tables.

## GitHub runner network compatibility

Supabase direct endpoints are IPv6-only without the IPv4 add-on. On an IPv4-only
GitHub runner use the Session pooler URL (port 5432) as the existing DATABASE_URL
secret. Copy the complete URL from Supabase Connect; the pooler username differs
from direct connections. Do not use transaction pooling (port 6543) for this
worker. Session pooling preserves each client session needed by the worker.
TLS certificate and hostname verification remain enabled.

Source: https://supabase.com/docs/guides/database/connecting-to-postgres

## Embedding services

Catalog publication registers embedding work in PostgreSQL using the Gemini
embedding contract. A drain and the pilot or name-term embedding modes require
the existing Zilliz collection, a Gemini API key, and Zilliz Cloud credentials.
Set these variables through the scraper environment bootstrap or through the
launching process. The examples below use empty secret placeholders; keep real
credentials out of committed files.

| Variable | Value |
|---|---|
| EMBEDDING_API_KEY | Gemini API key; required for drain, pilot, and filtered embedding modes |
| EMBEDDING_BASE_URL | HTTPS base URL without credentials, query, or fragment. Default `https://generativelanguage.googleapis.com/v1beta` |
| EMBEDDING_MODEL | Model identifier. Default `gemini-embedding-2` |
| EMBEDDING_DIMENSIONS | Vector dimension from 128 through 3072. Default `768` |
| EMBEDDING_BATCH_SIZE | Positive input count per call, maximum 100. Default `100` |
| EMBEDDING_CONCURRENCY | Parallel drain workers from 1 through 8. Default `1`; use 4 only for the documented one-time rebuild drain |
| EMBEDDING_REVISION | Positive integer used to request re-embedding on explicit backfill. Default `1` |
| EMBEDDING_PRODUCT_FIELDS | Ordered embedding fields. Default `item_name,manufacture_name,manufacture_item_description,quantity,unit_qty` |
| EMBEDDING_BACKFILL_NAME_TERMS | Comma-separated whole name tokens for filtered enrollment. A blank value selects the entire catalog |
| ZILLIZ_URI | HTTPS cluster endpoint such as https://cluster.example.invalid |
| ZILLIZ_TOKEN | Zilliz API key or username and password joined by a colon |
| ZILLIZ_COLLECTION | Existing collection name such as products |

Empty local placeholders:

```dotenv
EMBEDDING_API_KEY=
ZILLIZ_URI=https://cluster.example.invalid
ZILLIZ_TOKEN=
ZILLIZ_COLLECTION=products
```

GitHub Actions reads `EMBEDDING_API_KEY` from the repository secret of the same
name and reads non-secret overrides from repository variables. The workflow
defaults are `gemini-embedding-2`, 768 dimensions, the base URL above, revision
1, the five product fields above, batch size 100, and concurrency 1.

The adapter uses the pinned HTTP client already installed by the ingestor. It
checks explicit INT64 `primary_key`, the scalar `country_code` field, the single
FloatVector field named `vector`, and its one AUTOINDEX/COSINE index with the
configured dimension before upserting or deleting. The collection is a
single-vector schema; recreate it manually before enrollment as described in the
[operator runbook](operations.md#product-embedding-enrollment-and-drain). The
cluster credential needs collection and index description privileges and
permission to upsert, delete, and get entities. See
[the database guide](database.md#product-embedding-work) for the ID allocation.

## Market identities

[`contracts/market-identities.json`](../contracts/market-identities.json) is the
versioned, non-secret list of scraper chain identities and feed assignments.
`schemaVersion` identifies the manifest format. Pin a Git revision when consuming
the manifest. Feed assignments refer to stable chain IDs and carry the same
uppercase country code as their chain. The Israeli Carrefour chain ID remains
reserved with no active feed.

When adding a feed, update the typed registry in `ingestor.chains` and regenerate
the manifest from the repository root using the local Python 3.12 environment.

```powershell
& .venv312/Scripts/python.exe -c 'import json; from pathlib import Path; from ingestor.config import load_settings; Path("contracts/market-identities.json").write_text(json.dumps(load_settings({}).market_manifest(), indent=2) + chr(10), encoding="utf-8")'
```
