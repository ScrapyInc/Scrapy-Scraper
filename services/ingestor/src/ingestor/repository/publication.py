import json
import re
from datetime import datetime, timedelta
from time import monotonic

import psycopg
from psycopg.pq import TransactionStatus
from psycopg.types.json import Jsonb

from ..chains import FEEDS, Feed
from ..collection import ChainCollection
from ..embeddings.text import CONTRACT, EmbeddingContract
from ..logging.types import Logger
from ..normalization import tokenize
from ..runs.ownership import OwnershipError, RunOwnership
from ..xml_items import XML_COLUMNS, XmlProduct
from .admission import set_local_timeouts
from .connection import (
    clock_timestamp,
    require_datetime,
    require_str,
    require_str_list,
    require_uuid,
)
from .embeddings import lock_catalog, reconcile_publication, retire_removed

_INSERT = (
    "INSERT INTO public.products ("
    "country_code,chain_id,"
    "price_update_time,item_code,last_sale_date_time,item_type,item_name,"
    "manufacture_name,manufacture_country,manufacture_item_description,"
    "unit_qty,quantity,unit_of_measure,b_is_weighted,qty_in_package,"
    "item_price,unit_of_measure_price,allow_discount,item_status,is_weighted,"
    "sample_count,subchain_id,store_id,name_tokens,updated_at,run_id"
    ") VALUES ("
    "%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s"
    ")"
)

type _PreparedRow = tuple[object, ...]


class PublicationError(Exception):
    pass


_PUBLISH_FAILURE_TYPES = (
    PublicationError,
    OwnershipError,
    psycopg.Error,
    OSError,
    RuntimeError,
    ValueError,
    TypeError,
)


def _aware(value: datetime | None) -> bool:
    return isinstance(value, datetime) and value.utcoffset() is not None


def _opaque(value: object) -> object:
    return value


def _prepare(
    collection: ChainCollection,
) -> tuple[list[_PreparedRow], dict[str, dict[str, str]], Jsonb]:
    result = collection.aggregation
    attempted, successful = collection.attempted_branches, collection.successful_branches
    counters = (
        result.conflict_count,
        result.invalid_price_count,
        result.invalid_row_count,
        result.duplicate_row_count,
        result.missing_package_count,
        collection.failed_attempt_count,
    )
    if (
        not 0 <= len(successful) <= 3
        or not len(successful) <= len(attempted) <= 9
        or len(set(attempted)) != len(attempted)
        or len(set(successful)) != len(successful)
        or not set(successful).issubset(attempted)
        or any(branch.chain_id != result.chain_id for branch in attempted)
        or type(result.successful_branch_count) is not int
        or result.successful_branch_count != len(successful)
        or collection.failed_attempt_count != len(attempted) - len(successful)
        or any(type(value) is not int or value < 0 for value in counters)
        or (result.products and not successful)
        or len({product.item_code for product in result.products}) != len(result.products)
    ):
        raise PublicationError("INVALID_PUBLICATION")
    sampled = [
        {
            "subchain_id": branch.subchain_id,
            "store_id": branch.store_id,
            "successful": branch in successful,
        }
        for branch in attempted
    ]
    if len(json.dumps(sampled, ensure_ascii=False).encode("utf-8")) > 4096:
        raise PublicationError("INVALID_PUBLICATION")
    if result.products and not _aware(result.source_updated_at):
        raise PublicationError("INVALID_PUBLICATION")
    rows: list[_PreparedRow] = []
    product_fields: dict[str, dict[str, str]] = {}
    for product in result.products:
        if (
            not isinstance(product, XmlProduct)
            or product.chain_id != result.chain_id
            or type(product.sample_count) is not int
            or not 1 <= product.sample_count <= len(successful)
            or product.selected_branch not in successful
            or any(
                not isinstance(_opaque(key), str) or not isinstance(_opaque(val), str)
                for key, val in product.fields.items()
            )
            or product.fields.get("item_code") != product.item_code
            or not product.item_code
        ):
            raise PublicationError("INVALID_PUBLICATION")
        rows.append(
            (
                product.chain_id,
                *(product.fields.get(c) for c in XML_COLUMNS),
                product.sample_count,
                product.selected_branch.subchain_id,
                product.selected_branch.store_id,
                list(tokenize(product.fields.get("item_name", ""))),
            )
        )
        product_fields[product.item_code] = product.fields
    return rows, product_fields, Jsonb(sampled)


def _check_lease(
    connection: psycopg.Connection,
    owner: RunOwnership,
    chain_id: str,
    started_at: datetime,
) -> datetime:
    lease = connection.execute(
        "SELECT run_id,owner_token,expires_at FROM public.chain_leases "
        "WHERE chain_id=%s FOR UPDATE",
        (chain_id,),
    ).fetchone()
    now = clock_timestamp(connection)
    if min(owner.deadline, started_at + timedelta(minutes=45)) <= now:
        raise OwnershipError("RUN_DEADLINE_EXCEEDED")
    if (
        lease is None
        or require_uuid(lease[0]) != owner.run_id
        or require_uuid(lease[1]) != owner.token
        or require_datetime(lease[2]) <= now
    ):
        raise OwnershipError("LEASE_LOST")
    return now


def _lock_chain(
    connection: psycopg.Connection, owner: RunOwnership, chain_id: str
) -> tuple[datetime, datetime]:
    run = connection.execute(
        "SELECT status,requested_chains,started_at FROM public.refresh_runs WHERE id=%s FOR UPDATE",
        (owner.run_id,),
    ).fetchone()
    if (
        run is None
        or require_str(run[0]) != "RUNNING"
        or tuple(sorted(require_str_list(run[1]))) != owner.chains
    ):
        raise OwnershipError("LEASE_LOST")
    started_at = require_datetime(run[2])
    state = connection.execute(
        "SELECT status FROM public.refresh_run_chains WHERE run_id=%s AND chain_id=%s FOR UPDATE",
        (owner.run_id, chain_id),
    ).fetchone()
    if state is None or chain_id not in owner.chains:
        raise PublicationError("UNAUTHORIZED_CHAIN")
    if require_str(state[0]) not in ("PENDING", "RUNNING"):
        raise PublicationError("CHAIN_ALREADY_FINISHED")
    return started_at, _check_lease(connection, owner, chain_id, started_at)


def _extend_lease(
    connection: psycopg.Connection,
    owner: RunOwnership,
    chain_id: str,
    run_started_at: datetime,
    now: datetime,
    lease_seconds: int,
) -> datetime:
    expires_at = min(
        owner.deadline,
        run_started_at + timedelta(minutes=45),
        now + timedelta(seconds=lease_seconds),
    )
    if expires_at <= now:
        raise OwnershipError("RUN_DEADLINE_EXCEEDED")
    updated = connection.execute(
        "UPDATE public.chain_leases SET heartbeat_at=%s,expires_at=%s "
        "WHERE chain_id=%s AND run_id=%s AND owner_token=%s RETURNING expires_at",
        (now, expires_at, chain_id, owner.run_id, owner.token),
    ).fetchone()
    if updated is None or require_datetime(updated[0]) <= now:
        raise OwnershipError("LEASE_LOST")
    return now


def start_chain(connection: psycopg.Connection, owner: RunOwnership, chain_id: str) -> None:
    if not connection.autocommit or connection.info.transaction_status != TransactionStatus.IDLE:
        raise PublicationError("AUTOCOMMIT_CONNECTION_REQUIRED")
    with connection.transaction():
        set_local_timeouts(connection)
        _, now = _lock_chain(connection, owner, chain_id)
        connection.execute(
            "UPDATE public.refresh_run_chains SET status='RUNNING',"
            "started_at=coalesce(started_at,%s) WHERE run_id=%s AND chain_id=%s",
            (now, owner.run_id, chain_id),
        )


def _validate_publish_request(
    connection: psycopg.Connection,
    owner: RunOwnership,
    collection: ChainCollection,
    failure_code: str | None,
    lease_seconds: int,
) -> None:
    result = collection.aggregation
    if type(lease_seconds) is not int or not 1 <= lease_seconds <= 300:
        raise PublicationError("INVALID_PUBLICATION")
    if not connection.autocommit or connection.info.transaction_status != TransactionStatus.IDLE:
        raise PublicationError("AUTOCOMMIT_CONNECTION_REQUIRED")
    if result.chain_id not in owner.chains:
        raise PublicationError("UNAUTHORIZED_CHAIN")
    if failure_code is not None and (
        result.can_publish or not re.fullmatch(r"[A-Z][A-Z0-9_]{0,63}", failure_code)
    ):
        raise PublicationError("INVALID_FAILURE_CODE")


def _replace_catalog_products(
    connection: psycopg.Connection,
    owner: RunOwnership,
    chain_id: str,
    rows: list[_PreparedRow],
    product_fields: dict[str, dict[str, str]],
    now: datetime,
    feed: Feed | None,
    contract: EmbeddingContract,
) -> None:
    resolved_feed = (
        feed if feed is not None else next((entry for entry in FEEDS if entry.id == chain_id), None)
    )
    if resolved_feed is None or resolved_feed.chain_id != chain_id:
        raise PublicationError("INVALID_PUBLICATION_FEED")
    lock_catalog(connection, chain_id)
    identity = connection.execute(
        "SELECT country_code FROM public.chains WHERE id=%s FOR NO KEY UPDATE",
        (chain_id,),
    ).fetchone()
    if identity is None or identity[0] is None or identity[0] != resolved_feed.country_code:
        raise PublicationError("CATALOG_COUNTRY_MISMATCH")
    connection.execute("DELETE FROM public.products WHERE chain_id=%s", (chain_id,))
    with connection.cursor() as cursor:
        cursor.executemany(
            _INSERT, ((resolved_feed.country_code, *row, now, owner.run_id) for row in rows)
        )
    retire_removed(connection, chain_id)
    reconcile_publication(connection, chain_id, product_fields, contract=contract)


def _commit_publication(
    connection: psycopg.Connection,
    owner: RunOwnership,
    collection: ChainCollection,
    *,
    feed: Feed | None,
    failure_code: str | None,
    lease_seconds: int,
    contract: EmbeddingContract,
) -> tuple[list[_PreparedRow], datetime]:
    _validate_publish_request(connection, owner, collection, failure_code, lease_seconds)
    result = collection.aggregation
    rows, product_fields, sampled = _prepare(collection)
    with connection.transaction():
        set_local_timeouts(connection)
        run_started_at, now = _lock_chain(connection, owner, result.chain_id)
        now = _extend_lease(connection, owner, result.chain_id, run_started_at, now, lease_seconds)
        if result.can_publish:
            _replace_catalog_products(
                connection,
                owner,
                result.chain_id,
                rows,
                product_fields,
                now,
                feed,
                contract,
            )
        finished_at = clock_timestamp(connection)
        if result.can_publish:
            connection.execute(
                "UPDATE public.chains SET current_run_id=%s,catalog_updated_at=%s,"
                "source_updated_at=%s,product_count=%s WHERE id=%s",
                (
                    owner.run_id,
                    finished_at,
                    result.source_updated_at,
                    len(rows),
                    result.chain_id,
                ),
            )
        error_code = (
            None
            if result.can_publish
            else (
                failure_code
                or (
                    "NO_SUCCESSFUL_BRANCHES"
                    if not result.successful_branch_count
                    else "NO_PUBLISHABLE_PRODUCTS"
                )
            )
        )
        connection.execute(
            "UPDATE public.refresh_run_chains SET status=%s,attempt_count=%s,"
            "successful_branch_count=%s,sampled_branch_ids=%s,product_count=%s,invalid_row_count=%s,"
            "conflict_count=%s,source_updated_at=%s,error_code=%s,error_message=NULL,"
            "started_at=coalesce(started_at,%s),finished_at=%s WHERE run_id=%s AND chain_id=%s",
            (
                "SUCCEEDED" if result.can_publish else "FAILED",
                len(collection.attempted_branches),
                result.successful_branch_count,
                sampled,
                len(rows),
                result.invalid_row_count,
                result.conflict_count,
                result.source_updated_at,
                error_code,
                now,
                finished_at,
                owner.run_id,
                result.chain_id,
            ),
        )
        _check_lease(connection, owner, result.chain_id, run_started_at)
        connection.execute(
            "DELETE FROM public.chain_leases WHERE chain_id=%s AND run_id=%s",
            (result.chain_id, owner.run_id),
        )
    return rows, finished_at


def _log_publication_failure(logger: Logger | None, error: BaseException, started: float) -> None:
    if logger is not None:
        logger.error(
            "publication.failed",
            "Catalog publication rolled back",
            error=error,
            duration_ms=round((monotonic() - started) * 1000),
        )


def publish_collection(
    connection: psycopg.Connection,
    owner: RunOwnership,
    collection: ChainCollection,
    *,
    feed: Feed | None = None,
    logger: Logger | None = None,
    failure_code: str | None = None,
    lease_seconds: int = 300,
    contract: EmbeddingContract = CONTRACT,
) -> bool:
    result = collection.aggregation
    started = monotonic()
    if logger:
        logger = logger.child(run_id=str(owner.run_id), chain_id=result.chain_id)
    try:
        rows, finished_at = _commit_publication(
            connection,
            owner,
            collection,
            feed=feed,
            failure_code=failure_code,
            lease_seconds=lease_seconds,
            contract=contract,
        )
    except _PUBLISH_FAILURE_TYPES as error:
        _log_publication_failure(logger, error, started)
        raise
    if logger:
        logger.info(
            "publication.finished",
            "Chain outcome committed",
            published=result.can_publish,
            product_count=len(rows),
            source_updated_at=(
                result.source_updated_at.isoformat() if result.source_updated_at else None
            ),
            source_age_hours=(
                round((finished_at - result.source_updated_at).total_seconds() / 3600, 2)
                if result.source_updated_at
                else None
            ),
            duration_ms=round((monotonic() - started) * 1000),
        )
    return result.can_publish
