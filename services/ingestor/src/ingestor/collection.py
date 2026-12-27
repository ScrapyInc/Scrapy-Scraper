import re
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from time import monotonic

import httpx

from .chains import DEFERRED_CHAIN_IDS
from .config import Settings
from .logging.types import Logger
from .models import AggregationResult
from .providers.selected import select_catalogs
from .providers.stream import SourceError, decompress
from .providers.types import BranchIdentity, CatalogCandidate, Provider
from .runs.ownership import OwnershipError
from .selection import CandidateShuffler, collect_sample
from .xml_items import XmlAggregation, XmlCatalog, aggregate_xml_catalogs, parse_xml_catalog

_INVENTORY_ERRORS = (
    SourceError,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
    LookupError,
    ArithmeticError,
    httpx.HTTPError,
)


@dataclass(frozen=True)
class ChainCollection:
    aggregation: AggregationResult | XmlAggregation
    attempted_branches: tuple[BranchIdentity, ...]
    successful_branches: tuple[BranchIdentity, ...]
    failed_attempt_count: int


def _failure_code(error: BaseException, fallback: str) -> str:
    code = str(error) if isinstance(error, SourceError) else fallback
    if not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", code):
        return fallback
    return code


def _log_inventory_failure(logger: Logger, code: str, error: BaseException) -> None:
    logger.error("inventory.failed", "Source inventory failed", error_code=code, error=error)


def _fetch_inventory(
    provider: Provider, chain_id: str
) -> tuple[str, int, tuple[CatalogCandidate, ...]]:
    source_id = provider.source_chain_id
    if not re.fullmatch(r"\d{13}", source_id):
        raise SourceError("MISSING_IDENTITY")
    branches = provider.list_branches()
    candidates = select_catalogs(branches, provider.iter_files(), chain_id=chain_id)
    return source_id, len(branches), candidates


def _load_inventory(
    provider: Provider, chain_id: str, logger: Logger
) -> tuple[str, Sequence[CatalogCandidate]]:
    started = monotonic()
    logger.info("inventory.started", "Reading complete source inventory")
    try:
        source_id, branch_count, candidates = _fetch_inventory(provider, chain_id)
    except OwnershipError:
        raise
    except _INVENTORY_ERRORS as error:
        code = _failure_code(error, "INVENTORY_FAILURE")
        _log_inventory_failure(logger, code, error)
        raise SourceError(code) from None
    logger.info(
        "inventory.finished",
        "Complete inventory validated",
        branch_count=branch_count,
        candidate_count=len(candidates),
        duration_ms=round((monotonic() - started) * 1000),
    )
    return source_id, candidates


def _collect_branch_catalog(
    provider: Provider,
    candidate: CatalogCandidate,
    *,
    source_id: str,
    settings: Settings,
    logger: Logger,
    check: Callable[[], None] | None,
) -> XmlCatalog:
    ref = candidate.file
    if ref is None:
        raise SourceError("MISSING_SOURCE_TIME")
    payload = provider.download(ref)
    if check:
        check()
    if len(payload) > settings.provider_max_decompressed_bytes:
        raise SourceError("SIZE_LIMIT")
    xml = decompress(payload, limit=settings.provider_max_decompressed_bytes)
    if check:
        check()
    catalog = parse_xml_catalog(
        xml,
        branch=candidate.branch.identity,
        expected_source_chain_id=source_id,
        published_at=ref.published_at,
        max_bytes=settings.provider_max_decompressed_bytes,
    )
    if check:
        check()
    logger.child(branch_id=f"{ref.identity.subchain_id}/{ref.identity.store_id}").info(
        "catalog.parsed",
        "Full branch catalog validated",
        product_count=len(catalog.products),
        invalid_row_count=catalog.invalid_row_count,
        duplicate_row_count=catalog.duplicate_row_count,
        conflict_count=len(catalog.conflicting_codes),
        missing_source_pair_count=catalog.missing_package_count,
    )
    return catalog


def collect_chain(
    provider: Provider,
    *,
    chain_id: str,
    settings: Settings,
    logger: Logger,
    rng: CandidateShuffler | None = None,
    check: Callable[[], None] | None = None,
) -> ChainCollection:
    if chain_id in DEFERRED_CHAIN_IDS:
        raise SourceError("SOURCE_DEFERRED")
    if chain_id not in settings.enabled_chains:
        raise SourceError("CHAIN_DISABLED")
    logger = logger.child(chain_id=chain_id)
    if check:
        check()
    source_id, candidates = _load_inventory(provider, chain_id, logger)

    def collect(candidate: CatalogCandidate) -> XmlCatalog:
        return _collect_branch_catalog(
            provider,
            candidate,
            source_id=source_id,
            settings=settings,
            logger=logger,
            check=check,
        )

    sample = collect_sample(candidates, collect, logger, rng=rng)
    if check:
        check()
    aggregation = aggregate_xml_catalogs(
        tuple(success.catalog for success in sample.successful),
        chain_id=chain_id,
        logger=logger,
    )
    if check:
        check()
    return ChainCollection(
        aggregation,
        sample.attempted,
        tuple(success.identity for success in sample.successful),
        sample.failed_attempt_count,
    )
