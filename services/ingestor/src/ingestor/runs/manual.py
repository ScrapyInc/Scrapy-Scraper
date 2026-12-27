from collections.abc import Callable
from threading import Event
from time import monotonic
from uuid import UUID

import psycopg

from ..config import Settings
from ..logging.types import Logger
from ..repository.admission import admit_run, available_refresh_chains
from ..repository.connection import DatabaseConnectionError, connection_failure_diagnostic
from ..selection import CandidateShuffler
from .admission import AdmissionError
from .worker import ConnectionFactory, ProviderFactory, run_worker

_ADMISSION_ERRORS = (
    AdmissionError,
    DatabaseConnectionError,
    psycopg.Error,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
)


def _log_admission_failure(logger: Logger, error: Exception) -> None:
    code, message = connection_failure_diagnostic(error)
    if isinstance(error, AdmissionError):
        code, message = str(error), "Manual refresh admission failed"
    logger.error("run.admission_failed", message, error_code=code, error=error)


def run_manual(
    run_id: UUID | None = None,
    *,
    logger: Logger,
    execution_id: str = "",
    settings: Settings | None = None,
    connection_factory: ConnectionFactory | None = None,
    provider_factory: ProviderFactory | None = None,
    cancelled: Event | None = None,
    rng: CandidateShuffler | None = None,
    clock: Callable[[], float] = monotonic,
    after_publication: Callable[[], int] | None = None,
) -> int:
    if run_id is None:
        if connection_factory is None or settings is None:
            raise TypeError("Manual admission requires settings and connection_factory")
        try:
            with connection_factory() as connection:
                chains = available_refresh_chains(
                    connection, settings.enabled_chains, logger=logger
                )
                if not chains:
                    logger.warn("run.skipped", "No enabled requested chains to refresh")
                    return 0
                admitted = admit_run(connection, chains)
            run_id = admitted.id
        except _ADMISSION_ERRORS as error:
            _log_admission_failure(logger, error)
            return 1
        logger.info("run.admitted", "Manual refresh admitted automatically", run_id=str(run_id))
    return run_worker(
        run_id,
        execution_id=execution_id,
        settings=settings,
        connection_factory=connection_factory,
        provider_factory=provider_factory,
        logger=logger,
        cancelled=cancelled,
        rng=rng,
        clock=clock,
        after_publication=after_publication,
    )
