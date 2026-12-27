from collections import defaultdict
from collections.abc import Callable, Iterable, Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import ExitStack
from dataclasses import dataclass
from secrets import SystemRandom
from threading import Condition, Event, Lock
from time import monotonic, sleep

import httpx
import psycopg

from ..config import (
    ConfigurationError,
    load_embedding_service_settings,
    load_embedding_settings,
)
from ..logging import create_logger
from ..logging.types import Logger
from ..repository.connection import DatabaseConnectionError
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
TOTAL_BACKOFF_ALLOWED = 3
_CLEANUP_PAGE_SIZE = 128
_JITTER = SystemRandom()
_DRAIN_ERRORS = (
    DatabaseConnectionError,
    RemoteError,
    psycopg.Error,
    httpx.HTTPError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
)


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


@dataclass(slots=True)
class _WorkerResult(DrainResult):
    remote_error: RemoteError | None = None
    released: int = 0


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
    return max(_JITTER.uniform(delay / 2, delay), min(error.retry_after, 3_155_760_000))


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


class _SchemaCheck:
    def __init__(self, vector_store: ZillizVectorStore) -> None:
        self._vector_store = vector_store
        self._lock = Lock()
        self._checked = False
        self._error: RemoteError | None = None

    def __call__(self) -> RemoteError | None:
        with self._lock:
            if not self._checked:
                try:
                    self._vector_store.validate_schema()
                except RemoteError as failure:
                    self._error = failure
                self._checked = True
            return self._error

    def retry_throttled(self) -> None:
        with self._lock:
            if self._error is not None and self._error.http_status == 429:
                self._checked = False
                self._error = None


def _merge_worker_results(
    result: DrainResult, results: Sequence[_WorkerResult]
) -> list[RemoteError]:
    for worker in results:
        result.claimed += worker.claimed
        result.ready += worker.ready
        result.retry += worker.retry
        result.failed += worker.failed
        result.stale += worker.stale
        result.contract_mismatches += worker.contract_mismatches
    return [worker.remote_error for worker in results if worker.remote_error is not None]


def _select_throttle_error(errors: Sequence[RemoteError]) -> RemoteError:
    return max(
        (err for err in errors if err.http_status == 429),
        key=lambda err: err.retry_after,
        default=errors[0],
    )


def _pause_for_backoff(
    wake_at: float,
    active_clock: Callable[[], float],
    active_pause: Callable[[float], None],
    budget_reached: Callable[[], bool],
    cancelled: Callable[[], bool] | None,
) -> None:
    while not budget_reached() and (delay := wake_at - active_clock()) > 0:
        active_pause(delay if cancelled is None else min(delay, 0.25))


class _DrainCoordinator:
    def __init__(
        self,
        *,
        limit: int | None,
        document_ids: Sequence[int] | None,
        deadline: float,
        started: float,
        cancelled: Callable[[], bool] | None,
        logger: Logger | None,
        clock: Callable[[], float],
    ) -> None:
        self.limit = limit
        self.document_ids = document_ids
        self.deadline = deadline
        self.started = started
        self.cancelled = cancelled
        self.logger = logger
        self.clock = clock
        self.stopped = Event()
        self.interrupted = Event()
        self.claims = Condition()
        self.progress_lock = Lock()
        self.progress_ready = 0
        self.remaining = max(0, limit) if limit is not None else 0
        self.active_claims = 0

    def on_batch(self, ready: int) -> None:
        if self.logger is None or ready <= 0:
            return
        with self.progress_lock:
            self.progress_ready += ready
            total = self.progress_ready
        self.logger.info(
            "embeddings.drain_progress",
            "Embedding batch saved",
            batch_ready=ready,
            ready_count=total,
            elapsed_seconds=round(self.clock() - self.started, 1),
        )

    def budget_reached(self) -> bool:
        if self.cancelled is not None and self.cancelled():
            self.interrupted.set()
        return self.interrupted.is_set() or self.clock() >= self.deadline

    def check_budget(self) -> None:
        if self.budget_reached() or self.stopped.is_set():
            raise _DrainBudgetReached

    def claim(self, conn: psycopg.Connection, claim_size: int) -> tuple[ClaimedEmbedding, ...]:
        with self.claims:
            self.check_budget()
            reserved = claim_size if self.limit is None else min(claim_size, self.remaining)
            if not reserved:
                return ()
            if self.limit is not None:
                self.remaining -= reserved
            self.active_claims += 1
        jobs: tuple[ClaimedEmbedding, ...] = ()
        try:
            jobs = claim_due(conn, reserved, document_ids=self.document_ids)
        finally:
            with self.claims:
                if self.limit is not None:
                    self.remaining += reserved - len(jobs)
                self.active_claims -= 1
                if self.active_claims == 0:
                    self.claims.notify_all()
        return jobs

    def stop_claiming(self) -> None:
        with self.claims:
            self.stopped.set()
            self.claims.wait_for(lambda: self.active_claims == 0)

    def run_pool(
        self,
        connection: psycopg.Connection,
        embedder: GeminiEmbedder,
        vector_store: ZillizVectorStore,
        validate: Callable[[], RemoteError | None],
        connect: Callable[[], psycopg.Connection] | None,
        pool_size: int,
        claim_size: int,
    ) -> list[_WorkerResult]:
        def work(conn: psycopg.Connection) -> _WorkerResult:
            return _drain_worker(
                conn,
                embedder,
                vector_store,
                lambda worker_conn: self.claim(worker_conn, claim_size),
                self.check_budget,
                validate,
                self.stop_claiming,
                on_batch=self.on_batch,
            )

        if pool_size == 1:
            return [work(connection)]
        if connect is None:
            raise ValueError("Parallel embedding drains require a connection factory")
        active_connect = connect

        def connected_worker() -> _WorkerResult:
            with active_connect() as worker_conn:
                return work(worker_conn)

        with ThreadPoolExecutor(max_workers=pool_size) as pool:
            try:
                futures = [pool.submit(connected_worker) for _ in range(pool_size)]
                return [future.result() for future in as_completed(futures)]
            except BaseException:
                self.stop_claiming()
                raise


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
    concurrency: int = 1,
    connect: Callable[[], psycopg.Connection] | None = None,
    check_schema: Callable[[], RemoteError | None] | None = None,
    logger: Logger | None = None,
    clock: Callable[[], float] | None = None,
    pause: Callable[[float], None] | None = None,
) -> DrainResult:
    active_clock = clock or monotonic
    active_pause = pause or sleep
    started = active_clock()
    deadline = started + time_budget
    validate = check_schema or _SchemaCheck(vector_store)
    coordinator = _DrainCoordinator(
        limit=limit,
        document_ids=document_ids,
        deadline=deadline,
        started=started,
        cancelled=cancelled,
        logger=logger,
        clock=active_clock,
    )

    result = DrainResult()
    backoff_retries = 0
    pool_size, claim_size = concurrency, batch_size
    while True:
        results = coordinator.run_pool(
            connection, embedder, vector_store, validate, connect, pool_size, claim_size
        )
        errors = _merge_worker_results(result, results)
        if not errors:
            return result

        error = _select_throttle_error(errors)
        if error.http_status != 429:
            break
        backoff_retries += 1
        if backoff_retries > TOTAL_BACKOFF_ALLOWED or coordinator.budget_reached():
            break

        if limit is not None:
            coordinator.remaining += sum(worker.released for worker in results)
        pool_size = max(1, concurrency - backoff_retries)
        claim_size = max(1, batch_size - backoff_retries * 5)
        now = active_clock()
        delay = min(deadline - now, max(error.retry_after, 5 * 2 ** (backoff_retries - 1)))
        if delay <= 0:
            break
        if logger is None:
            logger = create_logger()
            coordinator.logger = logger
        logger.warn(
            "embeddings.rate_limit_backoff",
            "Embedding drain is stepping down after throttling",
            backoff_retries=backoff_retries,
            concurrency=pool_size,
            batch_size=claim_size,
            delay_seconds=delay,
            error_code=str(error),
        )
        _pause_for_backoff(
            now + delay, active_clock, active_pause, coordinator.budget_reached, cancelled
        )
        if coordinator.budget_reached():
            break
        if isinstance(validate, _SchemaCheck):
            validate.retry_throttled()
        coordinator.stopped.clear()

    result.stopped_for = str(error)
    result.remote_http_status = error.http_status
    result.remote_transport_error = error.transport_error
    return result


def _finish_job_claim(
    connection: psycopg.Connection,
    result: _WorkerResult,
    job: ClaimedEmbedding,
    status: str,
    delay: float = 0,
) -> bool:
    if not finish_claim(connection, job, status=status, delay_seconds=delay):
        result.stale += 1
        return False
    if status == "failed":
        result.failed += 1
    else:
        result.retry += 1
    return True


def _save_locked_vectors(
    connection: psycopg.Connection,
    vector_store: ZillizVectorStore,
    result: _WorkerResult,
    jobs: Sequence[ClaimedEmbedding],
    vectors: Sequence[Vectors],
    outstanding: dict[int, ClaimedEmbedding],
    check_budget: Callable[[], None],
    on_batch: Callable[[int], None] | None,
) -> None:
    pairs = sorted(zip(jobs, vectors, strict=True), key=lambda pair: pair[0].document_id)
    with ExitStack() as locks:
        locked: list[tuple[ClaimedEmbedding, Vectors]] = []
        for job, vector in pairs:
            if locks.enter_context(lock_vector_document(connection, job.document_id)):
                locked.append((job, vector))
            else:
                _finish_job_claim(connection, result, job, "pending", delay=1)
                del outstanding[job.document_id]

        locked_jobs = [job for job, _ in locked]
        check_budget()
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
            if on_batch is not None and ready > 0:
                on_batch(ready)
        else:
            result.stale += len(locked_jobs)
        for job in locked_jobs:
            del outstanding[job.document_id]


def _partition_claimed_jobs(
    connection: psycopg.Connection,
    result: _WorkerResult,
    jobs: Sequence[ClaimedEmbedding],
    outstanding: dict[int, ClaimedEmbedding],
) -> dict[EmbeddingContract, list[ClaimedEmbedding]]:
    groups: dict[EmbeddingContract, list[ClaimedEmbedding]] = defaultdict(list)
    for job in jobs:
        if job.fingerprint != fingerprint(job.passage, job.contract):
            result.contract_mismatches += 1
            _finish_job_claim(connection, result, job, "pending", delay=900)
            del outstanding[job.document_id]
        else:
            groups[job.contract].append(job)
    return groups


def _release_outstanding(
    connection: psycopg.Connection,
    result: _WorkerResult,
    stop_claiming: Callable[[], None],
    outstanding: Iterable[ClaimedEmbedding],
    error: RemoteError | None = None,
) -> None:
    stop_claiming()
    for job in outstanding:
        if error is None or error.http_status == 429:
            result.released += _finish_job_claim(connection, result, job, "pending")
        else:
            _finish_job_claim(connection, result, job, "pending", _retry_delay(job, error))
    result.remote_error = error


def _drain_worker(
    connection: psycopg.Connection,
    embedder: GeminiEmbedder,
    vector_store: ZillizVectorStore,
    claim: Callable[[psycopg.Connection], tuple[ClaimedEmbedding, ...]],
    check_budget: Callable[[], None],
    check_schema: Callable[[], RemoteError | None],
    stop_claiming: Callable[[], None],
    *,
    on_batch: Callable[[int], None] | None = None,
) -> _WorkerResult:
    result = _WorkerResult()
    while True:
        outstanding: dict[int, ClaimedEmbedding] = {}
        try:
            jobs = claim(connection)
            if not jobs:
                break
            outstanding = {job.document_id: job for job in jobs}
            result.claimed += len(jobs)
            check_budget()
            groups = _partition_claimed_jobs(connection, result, jobs, outstanding)
            if groups and (error := check_schema()) is not None:
                _release_outstanding(connection, result, stop_claiming, outstanding.values(), error)
                break
            for group in groups.values():
                for embedded_jobs, vectors in _embed(embedder, group, check_budget):
                    check_budget()
                    if vectors is None:
                        (job,) = embedded_jobs
                        _finish_job_claim(connection, result, job, "failed")
                        del outstanding[job.document_id]
                    else:
                        _save_locked_vectors(
                            connection,
                            vector_store,
                            result,
                            embedded_jobs,
                            vectors,
                            outstanding,
                            check_budget,
                            on_batch,
                        )
        except _DrainBudgetReached:
            _release_outstanding(connection, result, stop_claiming, outstanding.values())
            break
        except RemoteError as error:
            _release_outstanding(connection, result, stop_claiming, outstanding.values(), error)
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
    concurrency: int = 1,
    connect: Callable[[], psycopg.Connection] | None = None,
    logger: Logger | None = None,
) -> EmbeddingCycle:
    start = monotonic()
    initial_deadline = start + time_budget * 0.25
    pre_embedding_deadline = start + time_budget * 0.375
    embedding_deadline = start + time_budget * 0.875
    deadline = start + time_budget
    check_schema = _SchemaCheck(vector_store)

    def has_time(until: float) -> bool:
        return monotonic() < until and not (cancelled and cancelled())

    def cleanup(documents: Iterable[int], until: float) -> tuple[CleanupPhase, list[int]]:
        result = CleanupPhase()
        retries: list[int] = []
        candidates = iter(documents)
        while has_time(until):
            document_id = next(candidates, None)
            if document_id is None or not has_time(until):
                break
            result.attempted += 1
            if (error := check_schema()) is not None:
                result.error_code = str(error)
                retries.append(document_id)
                break
            if not has_time(until):
                retries.append(document_id)
                break
            try:
                if cleanup_retired_vector(connection, vector_store, document_id):
                    result.deleted += 1
                    continue
            except RemoteError as error:
                result.error_code = str(error)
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
        concurrency=concurrency,
        connect=connect,
        check_schema=check_schema,
        logger=logger,
    )
    after, _ = cleanup(last_retries, deadline)
    pending, unresolved = retired_vector_counts(connection)
    return EmbeddingCycle(initial, before, drained, after, pending, unresolved)


def _log_drain_config_error(logger: Logger, error: ConfigurationError) -> None:
    logger.error("embeddings.configuration_invalid", str(error))


def _log_drain_failure(logger: Logger, error: Exception) -> None:
    logger.error("embeddings.drain_failed", "Embedding drain stopped", error=error)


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
        embedding = load_embedding_settings(env)
    except ConfigurationError as error:
        _log_drain_config_error(logger, error)
        return 2
    try:
        with (
            connect() as connection,
            httpx.Client(timeout=httpx.Timeout(10, read=60, write=60), trust_env=False) as http,
        ):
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
                    dimensions=embedding.contract.dimensions,
                ),
                batch_size=batch_size,
                limit=limit,
                time_budget=time_budget,
                cancelled=cancelled,
                concurrency=embedding.concurrency,
                connect=connect,
                logger=logger,
            )
    except KeyboardInterrupt:
        logger.warn("embeddings.drain_cancelled", "Embedding drain cancelled")
        return 130
    except _DRAIN_ERRORS as error:
        _log_drain_failure(logger, error)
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
        remote_http_status=result.remote_http_status,
        remote_transport_error=result.remote_transport_error,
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
