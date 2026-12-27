import re
from collections.abc import Callable, Iterator, Sequence
from threading import Event
from time import monotonic
from uuid import UUID

import httpx
import psycopg

from ..chains import DEFERRED_CHAIN_IDS
from ..collection import ChainCollection, collect_chain
from ..config import ConfigurationError, Settings
from ..logging.types import Logger
from ..models import AggregationResult
from ..providers.stream import SourceError
from ..providers.types import Branch, Provider, PublishedFile
from ..repository.connection import DatabaseConnectionError, clock_timestamp
from ..repository.ownership import claim_run, heartbeat
from ..repository.publication import PublicationError, publish_collection, start_chain
from ..repository.recovery import failed_chains, finish_run, prune_runs, successful_chains
from ..selection import CandidateShuffler
from .ownership import LeaseGuard, OwnershipError
from .recovery import RecoveryError

type ConnectionFactory = Callable[[], psycopg.Connection]
type ProviderFactory = Callable[[str, Settings, float, Logger], Provider]

_WORKER_ERRORS = (
    OwnershipError,
    PublicationError,
    RecoveryError,
    ConfigurationError,
    DatabaseConnectionError,
    SourceError,
    psycopg.Error,
    httpx.HTTPError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
    LookupError,
    ArithmeticError,
)


def _failure_summary(
    failures: Sequence[tuple[str, str | None]],
) -> list[dict[str, str | None]]:
    return [{"chain_id": chain_id, "error_code": error_code} for chain_id, error_code in failures]


class _CheckedProvider:
    def __init__(self, provider: Provider, check: Callable[[], None]) -> None:
        self._provider, self._check = provider, check

    @property
    def source_chain_id(self) -> str:
        self._check()
        return self._provider.source_chain_id

    def list_branches(self) -> tuple[Branch, ...]:
        self._check()
        result = self._provider.list_branches()
        self._check()
        return result

    def iter_files(self) -> Iterator[PublishedFile]:
        self._check()
        for ref in self._provider.iter_files():
            self._check()
            yield ref
        self._check()

    def download(self, file: PublishedFile) -> bytes:
        self._check()
        result = self._provider.download(file)
        self._check()
        return result

    def close(self) -> None:
        self._provider.close()


def _source_code(error: BaseException) -> str:
    if isinstance(error, SourceError) and re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", str(error)):
        return str(error)
    return "PROVIDER_FAILURE"


def _log_collection_failed(chain_logger: Logger, failure: str, error: BaseException) -> None:
    chain_logger.error(
        "chain.collection_failed",
        "Chain collection failed",
        error_code=failure,
        error=error,
    )


def _log_run_failed(logger: Logger, code: str, error: BaseException, duration_ms: int) -> None:
    logger.error(
        "run.failed",
        "Refresh stopped",
        error_code=code,
        error=error,
        duration_ms=duration_ms,
    )


def _log_teardown_failed(logger: Logger, cleanup_error: BaseException) -> None:
    logger.error("run.teardown_failed", "Expiry reconciliation is required", error=cleanup_error)


def _log_after_publication_failed(logger: Logger, error: BaseException) -> None:
    logger.error("embeddings.drain_failed", "Post-refresh embedding drain stopped", error=error)


def _collect_single_chain(
    chain: str,
    settings: Settings,
    deadline: float,
    provider_factory: ProviderFactory,
    chain_logger: Logger,
    rng: CandidateShuffler | None,
    check: Callable[[], None],
) -> tuple[ChainCollection, str | None]:
    source: Provider | None = None
    result: ChainCollection | None = None
    failure: str | None = None
    try:
        check()
        source = provider_factory(chain, settings, deadline, chain_logger)
        result = collect_chain(
            _CheckedProvider(source, check),
            chain_id=chain,
            settings=settings,
            logger=chain_logger,
            rng=rng,
            check=check,
        )
    except OwnershipError:
        raise
    except _WORKER_ERRORS as error:
        failure = _source_code(error)
        _log_collection_failed(chain_logger, failure, error)
    finally:
        if source is not None:
            try:
                source.close()
            except _WORKER_ERRORS as error:
                chain_logger.warn(
                    "provider.close_failed",
                    "Provider cleanup failed",
                    error=error,
                )
    check()
    if result is None:
        result = ChainCollection(AggregationResult(chain, (), 0, 0, 0, 0, 0, 0), (), (), 0)
    return result, failure


def _handle_worker_failure(
    error: BaseException,
    cancelled: Event,
    started: float,
    clock: Callable[[], float],
    logger: Logger,
    connection_factory: ConnectionFactory,
    owner_box: list[object],
) -> int:
    from .ownership import RunOwnership

    is_cancelled = isinstance(error, KeyboardInterrupt) or cancelled.is_set()
    code = "WORKER_CANCELLED" if is_cancelled else "WORKER_FAILED"
    if isinstance(error, OwnershipError) and str(error) in (
        "LEASE_LOST",
        "HEARTBEAT_FAILED",
        "RUN_DEADLINE_EXCEEDED",
        "AUTHORIZED_CHAIN_UNAVAILABLE",
    ):
        code = str(error)
    _log_run_failed(logger, code, error, round((clock() - started) * 1000))
    owner = owner_box[0] if owner_box else None
    if isinstance(owner, RunOwnership):
        try:
            with connection_factory() as cleanup:
                status = finish_run(cleanup, owner, abort=True)
                chain_failures = failed_chains(cleanup, owner.run_id)
                chain_successes = successful_chains(cleanup, owner.run_id)
            logger.info(
                "run.teardown_finished",
                "Unfinished chains finalized",
                status=status,
                failed_chain_count=len(chain_failures),
                failed_chains=_failure_summary(chain_failures),
                successful_chain_count=len(chain_successes),
                successful_chains=list(chain_successes),
            )
        except _WORKER_ERRORS as cleanup_error:
            _log_teardown_failed(logger, cleanup_error)
    return 130 if is_cancelled else 1


def _opaque(value: object) -> object:
    return value


def run_worker(
    run_id: UUID,
    *,
    execution_id: str = "",
    settings: Settings | None = None,
    connection_factory: ConnectionFactory | None = None,
    provider_factory: ProviderFactory | None = None,
    logger: Logger,
    cancelled: Event | None = None,
    rng: CandidateShuffler | None = None,
    clock: Callable[[], float] = monotonic,
    after_publication: Callable[[], int] | None = None,
) -> int:
    if (
        not isinstance(_opaque(run_id), UUID)
        or not isinstance(_opaque(execution_id), str)
        or not re.fullmatch(r"[0-9]{1,30}(?::[0-9]{1,10})?", execution_id)
    ):
        logger.error("run.invalid", "Worker identity is invalid")
        return 2
    if settings is None or connection_factory is None or provider_factory is None:
        raise TypeError("Worker requires settings, connection_factory, and provider_factory")
    logger = logger.child(run_id=str(run_id), github_run_id=execution_id)
    active_cancelled = Event() if cancelled is None else cancelled
    started = clock()
    owner_box: list[object] = []
    published_any = False
    if not (
        0 < settings.heartbeat_seconds < settings.run_lease_seconds <= 300
        and 0 < settings.run_timeout_minutes <= 45
    ):
        logger.error("run.invalid", "Worker timing exceeds the configured contract")
        return 2
    if active_cancelled.is_set():
        logger.warn("run.cancelled", "Worker cancelled before claim")
        return 130
    try:
        with connection_factory() as connection:
            owner = claim_run(
                connection,
                run_id,
                execution_id,
                lease_seconds=settings.run_lease_seconds,
                timeout_seconds=settings.run_timeout_minutes * 60,
            )
            if owner is None:
                logger.info("run.skipped", "Run was not pending; no collection performed")
                return 0
            owner_box.append(owner)
            status, chain_failures, chain_successes, published_any = _execute_claimed_run(
                connection,
                connection_factory,
                provider_factory,
                settings,
                logger,
                owner,
                active_cancelled,
                rng,
                clock,
            )
    except KeyboardInterrupt as error:
        return _handle_worker_failure(
            error, active_cancelled, started, clock, logger, connection_factory, owner_box
        )
    except _WORKER_ERRORS as error:
        return _handle_worker_failure(
            error, active_cancelled, started, clock, logger, connection_factory, owner_box
        )
    else:
        logger.info(
            "run.finished",
            "Refresh completed",
            status=status,
            failed_chain_count=len(chain_failures),
            failed_chains=_failure_summary(chain_failures),
            successful_chain_count=len(chain_successes),
            successful_chains=list(chain_successes),
            duration_ms=round((clock() - started) * 1000),
        )
        return 0 if status == "SUCCEEDED" else 1
    finally:
        if published_any and after_publication is not None and not active_cancelled.is_set():
            try:
                after_publication()
            except KeyboardInterrupt as error:
                _log_after_publication_failed(logger, error)
            except _WORKER_ERRORS as error:
                _log_after_publication_failed(logger, error)


def _execute_claimed_run(
    connection: psycopg.Connection,
    connection_factory: ConnectionFactory,
    provider_factory: ProviderFactory,
    settings: Settings,
    logger: Logger,
    owner: object,
    cancelled: Event,
    rng: CandidateShuffler | None,
    clock: Callable[[], float],
) -> tuple[str, tuple[tuple[str, str | None], ...], tuple[str, ...], bool]:
    from .ownership import RunOwnership

    if not isinstance(owner, RunOwnership):
        raise OwnershipError("LEASE_LOST")
    if any(
        chain not in settings.enabled_chains or chain in DEFERRED_CHAIN_IDS
        for chain in owner.chains
    ):
        raise OwnershipError("AUTHORIZED_CHAIN_UNAVAILABLE")
    now = clock_timestamp(connection)
    remaining = (owner.deadline - now).total_seconds()
    if remaining <= 0:
        raise OwnershipError("RUN_DEADLINE_EXCEEDED")
    deadline = clock() + remaining
    logger.info("run.started", "Authorized refresh claimed", chain_count=len(owner.chains))
    published_any = False
    with connection_factory() as renewal:

        def renew() -> int:
            return heartbeat(
                renewal,
                owner,
                lease_seconds=settings.run_lease_seconds,
                timeout_seconds=settings.run_timeout_minutes * 60,
            )

        with LeaseGuard(
            renew,
            logger=logger,
            interval_seconds=settings.heartbeat_seconds,
            timeout_seconds=remaining,
            lease_seconds=settings.run_lease_seconds,
            retry_seconds=min(5, settings.heartbeat_seconds),
            monotonic=clock,
        ) as guard:

            def check() -> None:
                if cancelled.is_set():
                    raise OwnershipError("WORKER_CANCELLED")
                guard.check()

            for chain in owner.chains:
                check()
                feed = settings.publication_feed(chain)
                start_chain(connection, owner, chain)
                chain_logger = logger.child(chain_id=chain)
                chain_started = clock()
                result, failure = _collect_single_chain(
                    chain, settings, deadline, provider_factory, chain_logger, rng, check
                )
                published = publish_collection(
                    connection,
                    owner,
                    result,
                    feed=feed,
                    logger=chain_logger,
                    failure_code=failure,
                    lease_seconds=settings.run_lease_seconds,
                    contract=settings.embedding.contract,
                )
                published_any = published_any or published
                chain_logger.info(
                    "chain.finished",
                    "Chain refresh completed",
                    published=published,
                    attempt_count=len(result.attempted_branches),
                    successful_branch_count=len(result.successful_branches),
                    product_count=len(result.aggregation.products),
                    duration_ms=round((clock() - chain_started) * 1000),
                )
            check()
            status = finish_run(connection, owner)
            chain_failures = failed_chains(connection, owner.run_id)
            chain_successes = successful_chains(connection, owner.run_id)
    try:
        pruned = prune_runs(connection)
        logger.info(
            "retention.finished",
            "Operational retention checked",
            pruned_run_count=len(pruned),
        )
    except _WORKER_ERRORS as error:
        logger.warn("retention.failed", "Retention maintenance failed", error=error)
    return status, chain_failures, chain_successes, published_any
