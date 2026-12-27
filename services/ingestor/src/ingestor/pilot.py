import re
import sys
from collections.abc import Callable, Sequence
from time import monotonic
from typing import Protocol

import httpx

from .chains import DEFERRED_CHAIN_IDS
from .collection import ChainCollection, collect_chain
from .config import Settings
from .logging.types import Logger
from .providers.stream import SourceError
from .providers.types import Provider

_PILOT_ERRORS = (
    SourceError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
    LookupError,
    ArithmeticError,
    httpx.HTTPError,
)


class PilotProvider(Provider, Protocol):
    def close(self) -> None: ...


class ProviderFactory(Protocol):
    def __call__(
        self, chain: str, settings: Settings, deadline: float, logger: Logger, /
    ) -> PilotProvider: ...


def _log_pilot_failure(logger: Logger, chain: str, code: str, error: BaseException) -> None:
    logger.error(
        "pilot.chain_failed",
        "Production collection validation failed",
        chain_id=chain,
        error_code=code,
        error=error,
    )


def _collect_publishable(
    source: PilotProvider,
    chain: str,
    settings: Settings,
    logger: Logger,
    check: Callable[[], None],
) -> ChainCollection:
    result = collect_chain(source, chain_id=chain, settings=settings, logger=logger, check=check)
    if not result.aggregation.can_publish:
        raise SourceError("NO_PUBLISHABLE_PRODUCTS")
    return result


def run_pilot(
    chains: Sequence[str],
    settings: Settings,
    logger: Logger,
    provider_factory: ProviderFactory,
    *,
    clock: Callable[[], float] = monotonic,
) -> int:
    if (
        not chains
        or len(set(chains)) != len(chains)
        or any(c not in settings.enabled_chains or c in DEFERRED_CHAIN_IDS for c in chains)
    ):
        logger.error("pilot.invalid", "Pilot requires distinct enabled, nondeferred chains")
        return 2
    started = clock()
    deadline = started + settings.run_timeout_minutes * 60
    successes = 0

    def check() -> None:
        if clock() >= deadline:
            raise SourceError("TIME_LIMIT")

    for chain in chains:
        source: PilotProvider | None = None
        chain_started = clock()
        try:
            check()
            source = provider_factory(chain, settings, deadline, logger.child(chain_id=chain))
            result = _collect_publishable(source, chain, settings, logger, check)
        except _PILOT_ERRORS as error:
            code = str(error) if isinstance(error, SourceError) else "PROVIDER_FAILURE"
            if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", code):
                code = "PROVIDER_FAILURE"
            _log_pilot_failure(logger, chain, code, error)
        else:
            successes += 1
            logger.info(
                "pilot.chain_completed",
                "Production collection validated without publication",
                chain_id=chain,
                product_count=len(result.aggregation.products),
                successful_branch_count=len(result.successful_branches),
                attempt_count=len(result.attempted_branches),
                duration_ms=round((clock() - chain_started) * 1000),
            )
        finally:
            if source is not None:
                try:
                    source.close()
                except _PILOT_ERRORS as error:
                    logger.warn("pilot.close_failed", "Provider cleanup failed", error=error)
        if clock() >= deadline:
            break
    metrics: dict[str, int] = {}
    if sys.platform == "linux":
        import resource

        metrics["peak_rss_bytes"] = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
    logger.info(
        "pilot.finished",
        "Source-only production pilot finished",
        requested_chain_count=len(chains),
        successful_chain_count=successes,
        duration_ms=round((clock() - started) * 1000),
        **metrics,
    )
    return 0 if successes == len(chains) else 1
