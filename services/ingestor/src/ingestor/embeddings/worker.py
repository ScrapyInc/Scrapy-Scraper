"""Drain committed product revisions with bounded calls and fenced outcomes."""

from collections import defaultdict
from collections.abc import Callable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from random import uniform
from time import monotonic

import httpx
import psycopg

from ..config import ConfigurationError, load_embedding_service_settings
from ..logging.types import Logger
from ..repository.embeddings import (
    ClaimedEmbedding,
    begin_vector_write,
    claim_due,
    confirm_vector_write,
    delete_retired_revision,
    finish_claim,
    lock_vector_document,
    revision_is_deletable,
)
from .client import NvidiaEmbedder, Vectors
from .remote import RemoteError
from .text import EmbeddingContract, fingerprint
from .vector_store import ZillizVectorStore

DEFAULT_DRAIN_LIMIT = 128


@dataclass(slots=True)
class DrainResult:
    claimed: int = 0
    ready: int = 0
    retry: int = 0
    failed: int = 0
    stale: int = 0
    contract_mismatches: int = 0
    stopped_for: str | None = None


class _DrainBudgetReached(Exception):
    pass


def _embed(
    embedder: NvidiaEmbedder, jobs: Sequence[ClaimedEmbedding], check_budget: Callable[[], None]
) -> Iterator[tuple[ClaimedEmbedding, Vectors | None]]:
    check_budget()
    try:
        vectors = embedder.embed_batch([job.passage for job in jobs], jobs[0].contract)
    except RemoteError as error:
        if error.kind != "input":
            raise
        if len(jobs) == 1:
            yield jobs[0], None
            return
        middle = len(jobs) // 2
        yield from _embed(embedder, jobs[:middle], check_budget)
        yield from _embed(embedder, jobs[middle:], check_budget)
    else:
        yield from zip(jobs, vectors, strict=True)


def _retry_delay(job: ClaimedEmbedding, error: RemoteError) -> float:
    delay = min(900, 5 * 2 ** min(job.attempts - 1, 8))
    # Bound conversion of an untrusted header while honoring normal Retry-After values.
    return max(uniform(delay / 2, delay), min(error.retry_after, 3_155_760_000))


def cleanup_retired_vector(
    connection: psycopg.Connection, vector_store: ZillizVectorStore, document_id: int
) -> bool:
    with lock_vector_document(connection, document_id) as acquired:
        if not acquired:
            return False
        deletable = revision_is_deletable(connection, document_id)
        if deletable is None:
            return True
        if not deletable:
            return False
        vector_store.delete(document_id)
        return delete_retired_revision(connection, document_id)


def drain(
    connection: psycopg.Connection,
    embedder: NvidiaEmbedder,
    vector_store: ZillizVectorStore,
    *,
    batch_size: int,
    limit: int = DEFAULT_DRAIN_LIMIT,
    time_budget: float = 60,
    cancelled: Callable[[], bool] | None = None,
    document_ids: Sequence[int] | None = None,
) -> DrainResult:
    result = DrainResult()
    deadline = monotonic() + time_budget
    validated = False

    def check_budget() -> None:
        if monotonic() >= deadline or (cancelled is not None and cancelled()):
            raise _DrainBudgetReached

    def finish(job: ClaimedEmbedding, status: str, delay: float = 0) -> None:
        if not finish_claim(connection, job, status=status, delay_seconds=delay):
            result.stale += 1
        elif status == "ready":
            result.ready += 1
        elif status == "failed":
            result.failed += 1
        else:
            result.retry += 1

    def save_vector(job: ClaimedEmbedding, vectors: Vectors) -> None:
        with lock_vector_document(connection, job.document_id) as acquired:
            if not acquired:
                finish(job, "pending", delay=1)
                return
            unresolved = begin_vector_write(connection, job)
            if unresolved is None:
                result.stale += 1
                return
            vector_store.upsert(job.document_id, vectors)
            # A successful retry cannot settle an earlier unknown write.
            if not unresolved:
                confirm_vector_write(connection, job.document_id)
            finish(job, "ready")

    while result.claimed < limit:
        outstanding: dict[int, ClaimedEmbedding] = {}
        try:
            check_budget()
            jobs = claim_due(
                connection, min(batch_size, limit - result.claimed), document_ids=document_ids
            )
            if not jobs:
                break
            outstanding = {job.document_id: job for job in jobs}
            result.claimed += len(jobs)
            groups: dict[EmbeddingContract, list[ClaimedEmbedding]] = defaultdict(list)
            for job in jobs:
                if job.fingerprint != fingerprint(job.passage, job.contract):
                    result.contract_mismatches += 1
                    finish(job, "pending", delay=900)
                    del outstanding[job.document_id]
                else:
                    groups[job.contract].append(job)
            if groups and not validated:
                vector_store.validate_schema()
                validated = True
            for group in groups.values():
                for job, vectors in _embed(embedder, group, check_budget):
                    check_budget()
                    if vectors is None:
                        finish(job, "failed")
                    else:
                        save_vector(job, vectors)
                    del outstanding[job.document_id]
        except _DrainBudgetReached:
            for job in outstanding.values():
                finish(job, "pending")
            break
        except RemoteError as error:
            for job in outstanding.values():
                finish(job, "pending", _retry_delay(job, error))
            result.stopped_for = str(error)
            break

    return result


def run_embedding_drain(
    connect: Callable[[], psycopg.Connection],
    env: Mapping[str, str],
    batch_size: int,
    logger: Logger,
    *,
    limit: int = DEFAULT_DRAIN_LIMIT,
    cancelled: Callable[[], bool] | None = None,
) -> int:
    try:
        settings = load_embedding_service_settings(env)
    except ConfigurationError as error:
        logger.error("embeddings.configuration_invalid", str(error))
        return 2
    try:
        with connect() as connection, httpx.Client(timeout=10, trust_env=False) as http:
            result = drain(
                connection,
                NvidiaEmbedder(http, settings.nvidia_api_key, batch_size),
                ZillizVectorStore(
                    http, settings.zilliz_uri, settings.zilliz_token, settings.zilliz_collection
                ),
                batch_size=batch_size,
                limit=limit,
                cancelled=cancelled,
            )
    except KeyboardInterrupt:
        logger.warn("embeddings.drain_cancelled", "Embedding drain cancelled")
        return 130
    except Exception as error:
        logger.error("embeddings.drain_failed", "Embedding drain stopped", error=error)
        return 1

    log = logger.info
    if result.stopped_for or result.failed or result.retry:
        log = logger.warn
    log(
        "embeddings.drain_finished",
        "Embedding drain completed",
        claimed_count=result.claimed,
        ready_count=result.ready,
        retry_count=result.retry,
        failed_count=result.failed,
        stale_count=result.stale,
        contract_mismatch_count=result.contract_mismatches,
        error_code=result.stopped_for,
    )
    if cancelled is not None and cancelled():
        return 130
    return int(bool(result.stopped_for or result.failed or result.contract_mismatches))
