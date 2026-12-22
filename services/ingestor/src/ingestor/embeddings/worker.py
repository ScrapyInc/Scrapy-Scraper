"""Drain committed product revisions with bounded calls and fenced outcomes."""

from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from contextlib import ExitStack
from dataclasses import dataclass
from random import uniform
from time import monotonic

import httpx
import psycopg

from ..config import (
    ConfigurationError,
    load_embedding_service_settings,
    load_embedding_settings,
)
from ..logging.types import Logger
from ..repository.embeddings import (
    ClaimedEmbedding,
    begin_vector_writes,
    claim_due,
    delete_retired_revision,
    finish_claim,
    finish_vector_writes,
    lock_vector_document,
    retired_document_page,
    retired_vector_counts,
    revision_is_deletable,
)
from .client import GeminiEmbedder, Vectors
from .remote import RemoteError
from .text import EmbeddingContract, fingerprint
from .vector_store import ZillizVectorStore

DEFAULT_DRAIN_LIMIT = 128
DEFAULT_DRAIN_SECONDS = 60
MAX_DRAIN_SECONDS = 10_200
_CLEANUP_PAGE_SIZE = 128


@dataclass(slots=True)
class DrainResult:
    claimed: int = 0
    ready: int = 0
    retry: int = 0
    failed: int = 0
    stale: int = 0
    contract_mismatches: int = 0
    stopped_for: str | None = None
    remote_http_status: int | None = None
    remote_transport_error: str | None = None


class _DrainBudgetReached(Exception):
    pass


def _embed(
    embedder: GeminiEmbedder, jobs: Sequence[ClaimedEmbedding], check_budget: Callable[[], None]
) -> Iterator[tuple[Sequence[ClaimedEmbedding], Sequence[Vectors] | None]]:
    check_budget()
    try:
        vectors = embedder.embed_batch([job.passage for job in jobs], jobs[0].contract)
    except RemoteError as error:
        if error.kind != "input":
            raise
        if len(jobs) == 1:
            yield jobs, None
            return
        middle = len(jobs) // 2
        yield from _embed(embedder, jobs[:middle], check_budget)
        yield from _embed(embedder, jobs[middle:], check_budget)
    else:
        yield jobs, vectors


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
    embedder: GeminiEmbedder,
    vector_store: ZillizVectorStore,
    *,
    batch_size: int,
    limit: int | None = DEFAULT_DRAIN_LIMIT,
    time_budget: float = DEFAULT_DRAIN_SECONDS,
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
        elif status == "failed":
            result.failed += 1
        else:
            result.retry += 1

    def save_vectors(
        jobs: Sequence[ClaimedEmbedding],
        vectors: Sequence[Vectors],
        outstanding: dict[int, ClaimedEmbedding],
    ) -> None:
        pairs = sorted(zip(jobs, vectors, strict=True), key=lambda pair: pair[0].document_id)
        with ExitStack() as locks:
            locked = []
            for job, vector in pairs:
                if locks.enter_context(lock_vector_document(connection, job.document_id)):
                    locked.append((job, vector))
                else:
                    finish(job, "pending", delay=1)
                    del outstanding[job.document_id]

            locked_jobs = [job for job, _ in locked]
            prior_unresolved = begin_vector_writes(connection, locked_jobs)
            if prior_unresolved:
                vector_store.upsert_batch(
                    [
                        (job.document_id, job.country_code, vector.values)
                        for job, vector in locked
                        if job.document_id in prior_unresolved
                    ]
                )
                ready, stale = finish_vector_writes(connection, locked_jobs, prior_unresolved)
                result.ready += ready
                result.stale += stale
            else:
                result.stale += len(locked_jobs)
            for job in locked_jobs:
                del outstanding[job.document_id]

    while limit is None or result.claimed < limit:
        outstanding: dict[int, ClaimedEmbedding] = {}
        try:
            check_budget()
            jobs = claim_due(
                connection,
                batch_size if limit is None else min(batch_size, limit - result.claimed),
                document_ids=document_ids,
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
                for embedded_jobs, vectors in _embed(embedder, group, check_budget):
                    check_budget()
                    if vectors is None:
                        (job,) = embedded_jobs
                        finish(job, "failed")
                        del outstanding[job.document_id]
                    else:
                        save_vectors(embedded_jobs, vectors, outstanding)
        except _DrainBudgetReached:
            for job in outstanding.values():
                finish(job, "pending")
            break
        except RemoteError as error:
            for job in outstanding.values():
                finish(job, "pending", _retry_delay(job, error))
            result.stopped_for = str(error)
            result.remote_http_status = error.http_status
            result.remote_transport_error = error.transport_error
            break

    return result


@dataclass(slots=True)
class CleanupPhase:
    attempted: int = 0
    deleted: int = 0
    error_code: str | None = None


@dataclass(slots=True)
class EmbeddingCycle:
    initial: CleanupPhase
    before_embedding: CleanupPhase
    drain: DrainResult
    after_embedding: CleanupPhase
    cleanup_pending: int
    unresolved_writes: int


def _retired_documents(connection: psycopg.Connection) -> Iterator[int]:
    after = 0
    while page := retired_document_page(connection, after, _CLEANUP_PAGE_SIZE):
        yield from page
        after = page[-1]


def run_embedding_cycle(
    connection: psycopg.Connection,
    embedder: GeminiEmbedder,
    vector_store: ZillizVectorStore,
    *,
    batch_size: int,
    limit: int | None,
    time_budget: float,
    cancelled: Callable[[], bool] | None = None,
) -> EmbeddingCycle:
    start = monotonic()
    initial_deadline = start + time_budget * 0.25
    pre_embedding_deadline = start + time_budget * 0.375
    embedding_deadline = start + time_budget * 0.875
    deadline = start + time_budget
    validated = False

    def has_time(until: float) -> bool:
        return monotonic() < until and not (cancelled and cancelled())

    def cleanup(documents: Iterable[int], until: float) -> tuple[CleanupPhase, list[int]]:
        nonlocal validated
        result = CleanupPhase()
        retries: list[int] = []
        candidates = iter(documents)
        while has_time(until):
            document_id = next(candidates, None)
            if document_id is None or not has_time(until):
                break
            result.attempted += 1
            try:
                if not validated:
                    vector_store.validate_schema()
                    validated = True
                    if not has_time(until):
                        retries.append(document_id)
                        break
                if cleanup_retired_vector(connection, vector_store, document_id):
                    result.deleted += 1
                    continue
            except RemoteError as error:
                result.error_code = str(error)
                retries.append(document_id)
                if not validated:
                    break
                continue
            retries.append(document_id)
        return result, retries

    initial, first_retries = cleanup(_retired_documents(connection), initial_deadline)
    before, last_retries = cleanup(first_retries, pre_embedding_deadline)
    drained = drain(
        connection,
        embedder,
        vector_store,
        batch_size=batch_size,
        limit=limit,
        time_budget=max(0, embedding_deadline - monotonic()),
        cancelled=cancelled,
    )
    after, _ = cleanup(last_retries, deadline)
    pending, unresolved = retired_vector_counts(connection)
    return EmbeddingCycle(initial, before, drained, after, pending, unresolved)


def run_embedding_drain(
    connect: Callable[[], psycopg.Connection],
    env: Mapping[str, str],
    batch_size: int,
    logger: Logger,
    *,
    limit: int | None = DEFAULT_DRAIN_LIMIT,
    time_budget: float = DEFAULT_DRAIN_SECONDS,
    cancelled: Callable[[], bool] | None = None,
) -> int:
    try:
        settings = load_embedding_service_settings(env)
        dimensions = load_embedding_settings(env).contract.dimensions
    except ConfigurationError as error:
        logger.error("embeddings.configuration_invalid", str(error))
        return 2
    try:
        with connect() as connection, httpx.Client(timeout=10, trust_env=False) as http:
            cycle = run_embedding_cycle(
                connection,
                GeminiEmbedder(
                    http, settings.embedding_api_key, settings.embedding_base_url, batch_size
                ),
                ZillizVectorStore(
                    http,
                    settings.zilliz_uri,
                    settings.zilliz_token,
                    settings.zilliz_collection,
                    dimensions=dimensions,
                ),
                batch_size=batch_size,
                limit=limit,
                time_budget=time_budget,
                cancelled=cancelled,
            )
    except KeyboardInterrupt:
        logger.warn("embeddings.drain_cancelled", "Embedding drain cancelled")
        return 130
    except Exception as error:
        logger.error("embeddings.drain_failed", "Embedding drain stopped", error=error)
        return 1

    for phase_name, phase in (
        ("initial", cycle.initial),
        ("before_embedding", cycle.before_embedding),
        ("after_embedding", cycle.after_embedding),
    ):
        log_phase = logger.warn if phase.error_code else logger.info
        log_phase(
            "embeddings.cleanup_phase_finished",
            "Retired vector cleanup phase completed",
            phase=phase_name,
            attempted_count=phase.attempted,
            deleted_count=phase.deleted,
            error_code=phase.error_code,
        )

    result = cycle.drain
    log = logger.info
    if result.stopped_for or result.failed or result.retry or cycle.cleanup_pending:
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
        retired_pending_count=cycle.cleanup_pending,
        unresolved_write_count=cycle.unresolved_writes,
        error_code=result.stopped_for,
    )
    if cancelled is not None and cancelled():
        return 130
    return int(
        bool(
            result.stopped_for
            or result.failed
            or result.contract_mismatches
            or cycle.after_embedding.error_code
        )
    )
