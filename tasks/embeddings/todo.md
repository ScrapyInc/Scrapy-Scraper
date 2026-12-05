# Embedding ingestion implementation checklist

Paths below are relative to the scraper repository. Python modules listed by short name live under services/ingestor/src/ingestor. Run checks using the repository's Python 3.12 environment as documented in README.md.

## 1. Define product text and change detection

Dependencies — none. Scope — small. Files — embeddings/text.py and tests/unit/test_embedding_text.py.

- [x] Implement the five-field text contract and reproducible configuration fingerprint from plan.md.
- [x] Verify Hebrew, whitespace, repeated descriptions, missing names, leading zeros, and decimal quantities. Verify that changes to price preserve the fingerprint and changes to the formatted text or embedding contract update it.

Verification: 8 focused tests passed. Ruff lint and format checks and the package build passed. The two manual refresh unit failures reproduced on the pre-embedding baseline and were addressed by updating the database mocks.

## 2. Add PostgreSQL work state and document IDs

Dependencies — 1. Scope — medium. Files — migration and rollback under db/, repository/embeddings.py, and integration tests.

- [x] Persist product-scoped revisions, unique INT64 document IDs, current mappings, and lease and retry state. Index due work and document lookups. Keep vector payloads in Zilliz.
- [x] Verify forward and rollback migrations in a disposable test database. Two products with the same fingerprint have distinct IDs. A new revision has a different ID and makes only that product's previous mapping noncurrent.

### Checkpoint A

- [x] Run text and migration tests. Confirm the product API row shape is preserved and a current document ID resolves to exactly one chain product.

Verification: 23 text, migration, and work-state tests passed on disposable PostgreSQL 18. The ready lookup resolves one product per ID, and migration 007 preserves the product row shape.

## 3. Register work during chain publication

Dependencies — 1–2. Scope — medium. Files — repository/publication.py, repository/embeddings.py, and tests/integration/test_publication.py.

- [x] Reconcile product work and current mappings in the fenced catalog transaction. Preserve work state across unchanged refreshes and clear mappings on removal or ineligibility.
- [x] Test rollback, a price-only refresh, changed and blank text, product removal, and two products with identical input. Verify separate work for those products and zero remote calls inside publication.

Verification: 39 publication and refresh-worker integration tests passed. Covered price-only reuse, text changes, ineligibility, removals, separate IDs for identical inputs, and transaction rollback.

## 4. Implement NVIDIA batch embedding

Dependencies — 1. Scope — medium. Files — config.py, embeddings/client.py, and unit client and config tests.

- [x] Validate EMBEDDING_BATCH_SIZE as a positive integer with default 16. Request 2,048 dimensions in passage mode and derive 768 dimensions locally by truncating and L2-normalizing.
- [x] With a stub transport, verify 33 inputs yield batches of 16/16/1 by default and 8/8/8/8/1 with override 8. Preserve duplicate inputs from different products. Verify out-of-order results map by response index and malformed or non-finite vectors fail validation.

Verification: 14 stubbed client and configuration cases passed, including 33-input batch sizing, positional results and invalid vectors.

### Checkpoint B

- [x] Run publication and NVIDIA client tests. Confirm a simulated outage leaves the new catalog readable and work durable.

Verification: NVIDIA was stubbed to return a rate limit after publication. The catalog remained readable and work resumed on the original document IDs.

## 5. Connect to the existing Zilliz collection

Dependencies — 2 and 4. Scope — medium. Files — config.py, embeddings/vector_store.py, dependency manifest, vector store tests, and configuration docs.

- [x] Resolve ZILLIZ_URI, ZILLIZ_TOKEN, and ZILLIZ_COLLECTION through the scraper bootstrap. Implement and test validation of explicit INT64 IDs and both expected vector fields.
- [x] Verify that an upsert sends primary_key, vector2048, and vector768 together. Test repeated upserts by ID and distinct IDs for two products with identical text. Verify missing configuration, schema mismatches, and remote write failures are reported safely.
- [x] Confirm the live collection schema and indexes in the hosted environment.
- [x] Confirm exclusive reservation of the scraper document ID range before enabling writes.

Verification: 12 stubbed Zilliz and configuration cases passed. The REST adapter uses the existing pinned httpx dependency.

Live metadata verification (2026-12-05): the configured collection passed the scraper's schema and index validator. Collection statistics reported zero rows.

## 6. Drain and resume committed work

Dependencies — 2–5. Scope — medium. Files — repository/embeddings.py, embeddings/worker.py, cli.py, refresh workflow, and worker integration tests.

- [x] Run a bounded post-refresh drain and expose a resume command. Claim committed jobs, embed and upsert outside the database transaction, then mark the matching revision ready after Zilliz accepts it.
- [x] Test concurrent workers, lease expiry, retry after a Zilliz timeout, and restart after an upsert that succeeded before the ready update. A stale upsert must never overwrite the current revision's Zilliz document.
- [x] Test a provider outage and a Zilliz outage. In both cases, verify published products stay readable and the work can resume.

### Checkpoint C

- [x] Verify a fixture refresh, embedding batch, and Zilliz upsert end to end. Confirm that identical text across two chains results in two ready document IDs, each with both vectors.

Verification: 47 publication and worker integration cases passed, including a two-chain fixture refresh, separate IDs for identical text, both vectors per document, SKIP LOCKED, lease expiry, stale writes, input isolation, outages, and replay after a successful write.

## 7. Backfill the existing catalog

Dependencies — 1–6. Scope — medium. Files — repository/embeddings.py, cli.py, backfill integration tests, and operations docs.

- [x] Implement bounded, restartable traversal using the same product reconciliation and queue as refresh. Test reruns, concurrent chain replacement, product removal, and changed inputs. Verify an unchanged ready product makes zero new provider or Zilliz calls.
- [x] Report eligible, pending, ready, skipped, failed, and superseded counts. Document the hosted pilot.
- [x] Run the hosted pilot and record product documents saved per minute.
- [ ] Record attributable Zilliz physical storage use before any bulk run.

### Checkpoint D

- [x] Run unit tests, integration tests with explicit TEST_DATABASE_URL, both Ruff checks, and the package build using the README commands. Keep temporary output under Temp/.
- [x] Record offline verification separately from hosted pilot results. Confirm the runbook covers resume and a price-only refresh.

Verification: 552 tests passed on Python 3.12, including 137 integration tests on disposable PostgreSQL with an explicit TEST_DATABASE_URL. Both Ruff checks and the sdist/wheel build passed. The NVIDIA_NIM_KEY update was also verified by rerunning all 415 unit tests and the package build.
