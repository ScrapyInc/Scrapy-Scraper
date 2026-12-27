import re
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, date, datetime
from threading import Event
from zoneinfo import ZoneInfo

import httpx
import psycopg

from ..config import Settings
from ..logging.types import Logger
from ..providers.stream import SourceError
from ..repository.admission import available_refresh_chains
from ..repository.connection import DatabaseConnectionError
from ..repository.publication import PublicationError
from ..repository.schedule import claim_daily_run
from .admission import AdmissionError
from .ownership import OwnershipError
from .recovery import RecoveryError
from .worker import ConnectionFactory, ProviderFactory, run_worker


class ScheduleError(Exception):
    pass


_SCHEDULE_ERRORS = (
    AdmissionError,
    ScheduleError,
    OwnershipError,
    PublicationError,
    RecoveryError,
    DatabaseConnectionError,
    SourceError,
    psycopg.Error,
    httpx.HTTPError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
)


@dataclass(frozen=True, slots=True)
class ScheduleDecision:
    local_date: date
    permitted: bool
    reason: str
    delay_seconds: int


def _opaque(value: object) -> object:
    return value


def schedule_decision(now: datetime) -> ScheduleDecision:
    if not isinstance(_opaque(now), datetime) or now.utcoffset() is None:
        raise ScheduleError("INVALID_SCHEDULE_TIME")
    local = now.astimezone(ZoneInfo("Asia/Jerusalem"))
    target = local.replace(hour=1, minute=0, second=0, microsecond=0)
    delay = int((local - target).total_seconds())
    if local.hour < 1:
        reason = "BEFORE_WINDOW"
    else:
        reason = "READY" if delay == 0 else "DELAYED"
    return ScheduleDecision(local.date(), local.hour >= 1, reason, max(0, delay))


def _log_schedule_failure(logger: Logger, code: str, error: BaseException) -> None:
    logger.error("schedule.failed", "Scheduled admission failed", error_code=code, error=error)


def run_scheduled(
    *,
    settings: Settings,
    execution_id: str,
    connection_factory: ConnectionFactory,
    provider_factory: ProviderFactory,
    logger: Logger,
    now: datetime | None = None,
    cancelled: Event | None = None,
    after_publication: Callable[[], int] | None = None,
) -> int:
    if not isinstance(_opaque(execution_id), str) or not re.fullmatch(
        r"[0-9]{1,30}(?::[0-9]{1,10})?", execution_id
    ):
        logger.error("schedule.invalid", "Execution correlation is invalid")
        return 2
    if cancelled is not None and cancelled.is_set():
        logger.warn("schedule.cancelled", "Schedule cancelled before admission")
        return 130
    logger = logger.child(github_run_id=execution_id)
    try:
        decision = schedule_decision(datetime.now(UTC) if now is None else now)
        logger = logger.child(
            local_date=decision.local_date.isoformat(),
            timezone="Asia/Jerusalem",
            delay_seconds=decision.delay_seconds,
        )
        if not decision.permitted:
            logger.warn(
                "schedule.skipped", "Invocation before the scheduled time", reason=decision.reason
            )
            return 0
        if decision.reason == "DELAYED":
            logger.warn("schedule.delayed", "Scheduled refresh starting after its target time")
        with connection_factory() as connection:
            chains = available_refresh_chains(connection, settings.enabled_chains, logger=logger)
            if not chains:
                logger.warn("schedule.skipped", "No enabled requested chains to refresh")
                return 0
            result = claim_daily_run(
                connection, decision.local_date, chains, execution_id=execution_id
            )
        if result.outcome == "ALREADY_CLAIMED":
            logger.info(
                "schedule.skipped",
                "Local date already claimed",
                run_id=str(result.run_id),
                reason=result.outcome,
            )
            return 0
        if result.outcome == "SCHEDULE_CONFLICT":
            logger.warn(
                "schedule.conflict",
                "Scheduled chains overlap an existing reservation",
                run_id=str(result.run_id),
            )
            return 1
        logger.info(
            "schedule.admitted",
            "Daily refresh reserved",
            run_id=str(result.run_id),
            chain_count=len(chains),
        )
        return run_worker(
            result.run_id,
            execution_id=execution_id,
            settings=settings,
            connection_factory=connection_factory,
            provider_factory=provider_factory,
            logger=logger,
            cancelled=cancelled,
            after_publication=after_publication,
        )
    except KeyboardInterrupt as error:
        _log_schedule_failure(logger, "SCHEDULE_FAILED", error)
        return 130
    except _SCHEDULE_ERRORS as error:
        code = (
            str(error) if isinstance(error, (AdmissionError, ScheduleError)) else "SCHEDULE_FAILED"
        )
        _log_schedule_failure(logger, code, error)
        return 130 if (cancelled is not None and cancelled.is_set()) else 1
