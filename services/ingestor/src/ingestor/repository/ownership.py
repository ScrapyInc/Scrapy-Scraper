import re
from datetime import timedelta
from uuid import UUID, uuid4

import psycopg
from psycopg.errors import LockNotAvailable
from psycopg.pq import TransactionStatus

from ..runs.ownership import OwnershipError, RunOwnership, TransientOwnershipError
from .admission import set_local_timeouts
from .connection import (
    clock_timestamp,
    require_datetime,
    require_str,
    require_str_list,
    require_uuid,
)


def _validate(connection: psycopg.Connection, lease_seconds: int, timeout_seconds: int) -> None:
    if any(
        type(value) is not int or not 1 <= value <= maximum
        for value, maximum in ((lease_seconds, 300), (timeout_seconds, 2700))
    ):
        raise OwnershipError("INVALID_OWNERSHIP_TIMING")
    if not connection.autocommit or connection.info.transaction_status != TransactionStatus.IDLE:
        raise OwnershipError("AUTOCOMMIT_CONNECTION_REQUIRED")


def claim_run(
    connection: psycopg.Connection,
    run_id: UUID,
    execution_id: str,
    *,
    lease_seconds: int = 300,
    timeout_seconds: int = 2700,
) -> RunOwnership | None:
    if not re.fullmatch(r"[0-9]{1,30}(?::[0-9]{1,10})?", execution_id):
        raise OwnershipError("INVALID_EXECUTION_ID")
    _validate(connection, lease_seconds, timeout_seconds)
    with connection.transaction():
        set_local_timeouts(connection)
        row = connection.execute(
            "SELECT status,requested_chains FROM public.refresh_runs WHERE id=%s FOR UPDATE",
            (run_id,),
        ).fetchone()
        if row is None or row[0] != "PENDING":
            return None
        chains = tuple(sorted(require_str_list(row[1])))
        leases = connection.execute(
            "SELECT chain_id,expires_at FROM public.chain_leases "
            "WHERE run_id=%s ORDER BY chain_id FOR UPDATE",
            (run_id,),
        ).fetchall()
        now = clock_timestamp(connection)
        pending = connection.execute(
            "SELECT chain_id FROM public.refresh_run_chains "
            "WHERE run_id=%s AND status='PENDING' ORDER BY chain_id",
            (run_id,),
        ).fetchall()
        if (
            tuple(require_str(lease[0]) for lease in leases) != chains
            or tuple(require_str(chain[0]) for chain in pending) != chains
            or any(require_datetime(lease[1]) <= now for lease in leases)
        ):
            raise OwnershipError("LEASE_LOST")
        token = uuid4()
        deadline = now + timedelta(seconds=timeout_seconds)
        connection.execute(
            "UPDATE public.refresh_runs SET status='RUNNING',started_at=%s,github_run_id=%s,"
            "dispatch_state=CASE WHEN dispatch_state='NOT_REQUIRED' THEN 'NOT_REQUIRED' "
            "ELSE 'ACKNOWLEDGED' END "
            "WHERE id=%s",
            (now, execution_id, run_id),
        )
        connection.execute(
            "UPDATE public.chain_leases SET owner_token=%s,heartbeat_at=%s,expires_at=%s "
            "WHERE run_id=%s",
            (token, now, min(deadline, now + timedelta(seconds=lease_seconds)), run_id),
        )
    return RunOwnership(run_id, chains, token, deadline)


def _renew_leases_in_transaction(
    connection: psycopg.Connection,
    owner: RunOwnership,
    lease_seconds: int,
    timeout_seconds: int,
) -> int:
    with connection.transaction():
        set_local_timeouts(connection)
        row = connection.execute(
            "SELECT status,requested_chains,started_at FROM public.refresh_runs "
            "WHERE id=%s FOR UPDATE",
            (owner.run_id,),
        ).fetchone()
        if (
            row is None
            or row[0] != "RUNNING"
            or tuple(sorted(require_str_list(row[1]))) != owner.chains
        ):
            raise OwnershipError("LEASE_LOST")
        active = tuple(
            require_str(item[0])
            for item in connection.execute(
                "SELECT chain_id FROM public.refresh_run_chains "
                "WHERE run_id=%s AND status IN ('PENDING','RUNNING') ORDER BY chain_id",
                (owner.run_id,),
            ).fetchall()
        )
        leases = connection.execute(
            "SELECT chain_id,owner_token,expires_at FROM public.chain_leases "
            "WHERE run_id=%s AND chain_id=ANY(%s) ORDER BY chain_id FOR UPDATE",
            (owner.run_id, list(active)),
        ).fetchall()
        now = clock_timestamp(connection)
        deadline = min(
            owner.deadline, require_datetime(row[2]) + timedelta(seconds=timeout_seconds)
        )
        if deadline <= now:
            raise OwnershipError("RUN_DEADLINE_EXCEEDED")
        if tuple(require_str(lease[0]) for lease in leases) != active or any(
            require_uuid(lease[1]) != owner.token or require_datetime(lease[2]) <= now
            for lease in leases
        ):
            raise OwnershipError("LEASE_LOST")
        connection.execute(
            "UPDATE public.chain_leases SET heartbeat_at=%s,expires_at=%s "
            "WHERE run_id=%s AND chain_id=ANY(%s)",
            (
                now,
                min(deadline, now + timedelta(seconds=lease_seconds)),
                owner.run_id,
                list(active),
            ),
        )
        return len(active)


def heartbeat(
    connection: psycopg.Connection,
    owner: RunOwnership,
    *,
    lease_seconds: int = 300,
    timeout_seconds: int = 2700,
) -> int:
    _validate(connection, lease_seconds, timeout_seconds)
    try:
        return _renew_leases_in_transaction(connection, owner, lease_seconds, timeout_seconds)
    except LockNotAvailable:
        raise TransientOwnershipError("HEARTBEAT_CONTENDED") from None
