# Scrapy-Scraper product embedding ingestion

## Outcome

Each eligible supermarket product has its own document in the existing Zilliz collection, with both 2,048- and 768-dimensional vectors. Product identity is the scraper's (chain_id, item_code) pair. Products with identical text across supermarkets or across item codes get separate NVIDIA inputs and separate Zilliz documents. PostgreSQL holds the catalog, durable work state, and the current product-to-document mapping.

## Ingestion flow

1. Keep the existing XML collection, aggregation, and chain lease checks. Build embedding text from each eligible final row in repository/publication.py.
2. In the catalog replacement transaction, reconcile the embedding state for each product. Keep its existing document ID and work state when the input text and embedding configuration match. For a new product or a changed input, allocate a new document ID, record pending work, and update the product's current mapping. Clear the mapping for a removed product or one that becomes ineligible. A failed refresh rolls back the catalog and the embedding work together.
3. The scraper worker claims due jobs from PostgreSQL in a short transaction using SKIP LOCKED and expiring lease tokens. After commit, send one text input per claimed product to NVIDIA NIM in passage mode using NVIDIA_NIM_KEY. EMBEDDING_BATCH_SIZE is a positive integer with default 16.
4. Request 2,048 dimensions from nvidia/nemotron-3.5-embed-8b. Validate the response by input index, then take the first 768 values from each vector and L2-normalize them. Validate that both vectors are finite and the normalization succeeded.
5. Upsert one document per claimed product revision into Zilliz. Send its allocated INT64 primary_key, vector2048, and vector768 together. After Zilliz accepts the upsert, mark that revision ready using the claim token. Backfill uses the same pipeline.

## Product identity and reuse

Build text in this order: item_name, manufacture_name, manufacture_item_description, then quantity and unit_qty together. Trim and collapse whitespace, omit empty components, and suppress a description equal to the normalized title. Preserve source language, decimals, and meaningful punctuation. Require a nonblank title or description. Exclude SKU, chain, price, timestamps, and flags from the text.

Fingerprint the exact text and embedding contract, including the text format version, model, passage mode, and both output dimensions. Compare that fingerprint only against the same product's current revision. Price and availability changes reuse that product's vectors because they do not change its input. Even an identical fingerprint on another product creates separate work. Keep the product's numeric document ID stable across retries and unchanged refreshes. Allocate a fresh ID for each new revision so a delayed write can only affect its own Zilliz document.

## Zilliz configuration

Use the existing collection and runtime environment variables ZILLIZ_URI, ZILLIZ_TOKEN, and ZILLIZ_COLLECTION. Resolve them through the scraper environment bootstrap when the worker runs. Use placeholder values in documentation.

Verify the existing collection has an explicit INT64 primary_key with Auto ID disabled and FLOAT_VECTOR fields vector2048 and vector768 with their respective dimensions. Expect AUTOINDEX with COSINE on both fields. Verify settings against the existing collection and report mismatches without recreating it. PostgreSQL stores document IDs and job metadata. The vector payloads are persisted in Zilliz.

## Failure handling

- Fence PostgreSQL completion and retry updates with the lease token. Retry ambiguous remote writes using the same document ID so retries converge on one Zilliz row. A stale revision cannot mark its replacement ready or overwrite its vectors.
- Route lookups from Zilliz IDs through PostgreSQL's current ready mapping. Superseded rows can still physically exist in Zilliz after a refresh or a late write. Measure their accumulation during rollout and account for them in capacity planning. Any cleanup must follow the project's retention rules.
- Retry transient failures from NVIDIA or Zilliz with bounded exponential backoff and jitter, honoring Retry-After when present. Split oversized NVIDIA requests and isolate permanently invalid inputs. Pause the worker on authentication or schema errors while preserving recoverable work.
- Start a bounded drain after successful publication, outside the chain transaction and lease. Provide a CLI resume command for runs without a new refresh. Report drain failures separately from catalog publication. Keep credentials, vectors, and raw product payloads out of logs.

## Delivery and backfill

Follow the ordered slices in [the checklist](todo.md). Roll out by applying the PostgreSQL migration, checking the existing Zilliz collection, publishing work, then enabling the worker and backfill.

Read current products in bounded keyset pages. Coordinate each page with publication using the same chain locking order or equivalent transactional current-row validation. Reuse unchanged current revisions across refresh and backfill. Confirm that paging and restart preserve the latest product revision.

Use up to 1,000 eligible product rows for the hosted pilot. Include two rows with identical input text to verify separate NVIDIA inputs and document IDs. Record successful product documents per minute, failures, and Zilliz storage. Use the current eligible product count for the full-run estimate. The earlier 113,133 chain-product rows would use about 1.27 GB of raw float32 vector data if every row is eligible, before indexes, metadata, and superseded revisions.
