from datetime import datetime, timedelta
from uuid import UUID

import psycopg
from psycopg.pq import TransactionStatus

from ..runs.ownership import OwnershipError, RunOwnership
from ..runs.recovery import ChainStatus, RecoveryError, RunStatus, final_status
from .connection import (
    clock_timestamp,
    require_datetime,
    require_int,
    require_optional_datetime,
    require_optional_str,
    require_str,
    require_str_list,
    require_uuid,
)


def _require_idle(connection: psycopg.Connection) -> None:
    if not connection.autocommit or connection.info.transaction_status != TransactionStatus.IDLE:
        raise RecoveryError("AUTOCOMMIT_CONNECTION_REQUIRED")


def _timeouts(connection: psycopg.Connection) -> None:
    connection.execute("SET LOCAL lock_timeout = '5s'")
    connection.execute("SET LOCAL statement_timeout = '15s'")


def _states(connection: psycopg.Connection, run_id: UUID) -> list[tuple[str, str]]:
    rows = connection.execute(
        "SELECT chain_id,status FROM public.refresh_run_chains WHERE run_id=%s ORDER BY chain_id",
        (run_id,),
    ).fetchall()
    return [(require_str(row[0]), require_str(row[1])) for row in rows]


def _finalize(
    connection: psycopg.Connection,
    run_id: UUID,
    now: datetime,
    error_code: str | None = None,
) -> str:
    status = final_status(tuple(state for _, state in _states(connection, run_id)))
    connection.execute(
        "UPDATE public.refresh_runs SET status=%s,finished_at=%s,error_code=%s WHERE id=%s",
        (status, now, None if status == "SUCCEEDED" else error_code or "CHAIN_FAILURE", run_id),
    )
    connection.execute("DELETE FROM public.chain_leases WHERE run_id=%s", (run_id,))
    return status


def _fail_unfinished(
    connection: psycopg.Connection, run_id: UUID, now: datetime, error_code: str
) -> None:
    connection.execute(
        "UPDATE public.refresh_run_chains SET status='FAILED',finished_at=%s,"
        "error_code=%s,error_message=NULL WHERE run_id=%s AND status IN ('PENDING','RUNNING')",
        (now, error_code, run_id),
    )


def _reconcile_one(connection: psycopg.Connection, run_id: UUID) -> bool:
    run = connection.execute(
        "SELECT status,created_at,started_at FROM public.refresh_runs WHERE id=%s FOR UPDATE",
        (run_id,),
    ).fetchone()
    if run is None:
        return False
    run_status = require_str(run[0])
    if run_status not in ("PENDING", "RUNNING"):
        return False
    created_at = require_datetime(run[1])
    started_at = require_optional_datetime(run[2])
    active = tuple(
        chain_id
        for chain_id, state in _states(connection, run_id)
        if state in ("PENDING", "RUNNING")
    )
    raw_leases = connection.execute(
        "SELECT chain_id,owner_token,expires_at FROM public.chain_leases "
        "WHERE run_id=%s ORDER BY chain_id FOR UPDATE",
        (run_id,),
    ).fetchall()
    now = clock_timestamp(connection)
    if not active:
        _finalize(connection, run_id, now)
        return True
    leases = [
        (require_str(lease[0]), require_uuid(lease[1]), require_datetime(lease[2]))
        for lease in raw_leases
        if require_str(lease[0]) in active
    ]
    reason: str | None = None
    if run_status == "PENDING" and created_at + timedelta(minutes=30) <= now:
        reason = "DISPATCH_EXPIRED"
    elif (
        run_status == "RUNNING"
        and started_at is not None
        and started_at + timedelta(minutes=45) <= now
    ):
        reason = "RUN_DEADLINE_EXCEEDED"
    elif tuple(lease[0] for lease in leases) != active:
        reason = "LEASE_MISSING"
    elif any(lease[2] <= now for lease in leases):
        reason = "DISPATCH_EXPIRED" if run_status == "PENDING" else "LEASE_EXPIRED"
    elif len({lease[1] for lease in leases}) != 1:
        reason = "LEASE_INCONSISTENT"
    if reason is None:
        return False
    _fail_unfinished(connection, run_id, now, reason)
    _finalize(connection, run_id, now, reason)
    return True


def reconcile_for_admission(
    connection: psycopg.Connection, chains: tuple[str, ...]
) -> tuple[UUID, ...]:
    rows = connection.execute(
        "SELECT id FROM public.refresh_runs WHERE status IN ('PENDING','RUNNING') "
        "AND requested_chains && %s ORDER BY id",
        (list(chains),),
    ).fetchall()
    return tuple(
        run_id for row in rows if _reconcile_one(connection, (run_id := require_uuid(row[0])))
    )


def reconcile_expired(connection: psycopg.Connection) -> tuple[UUID, ...]:
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        rows = connection.execute(
            "SELECT id FROM public.refresh_runs WHERE status IN ('PENDING','RUNNING') ORDER BY id"
        ).fetchall()
        changed = tuple(
            run_id for row in rows if _reconcile_one(connection, (run_id := require_uuid(row[0])))
        )
    return changed


def get_run_status(connection: psycopg.Connection, run_id: UUID) -> RunStatus | None:
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        _reconcile_one(connection, run_id)
        row = connection.execute(
            "SELECT id,status,dispatch_state,requested_chains,created_at,started_at,finished_at,"
            "error_code,github_run_id FROM public.refresh_runs WHERE id=%s",
            (run_id,),
        ).fetchone()
        if row is None:
            return None
        chains = connection.execute(
            "SELECT chain_id,status,attempt_count,successful_branch_count,product_count,"
            "invalid_row_count,"
            "conflict_count,source_updated_at,error_code FROM public.refresh_run_chains "
            "WHERE run_id=%s ORDER BY chain_id",
            (run_id,),
        ).fetchall()
        chain_statuses = tuple(
            ChainStatus(
                require_str(chain[0]),
                require_str(chain[1]),
                require_int(chain[2]),
                require_int(chain[3]),
                require_int(chain[4]),
                require_int(chain[5]),
                require_int(chain[6]),
                require_optional_datetime(chain[7]),
                require_optional_str(chain[8]),
            )
            for chain in chains
        )
        result = RunStatus(
            require_uuid(row[0]),
            require_str(row[1]),
            require_str(row[2]),
            require_str_list(row[3]),
            require_datetime(row[4]),
            require_optional_datetime(row[5]),
            require_optional_datetime(row[6]),
            require_optional_str(row[7]),
            require_optional_str(row[8]),
            chain_statuses,
        )
    return result


def failed_chains(
    connection: psycopg.Connection, run_id: UUID
) -> tuple[tuple[str, str | None], ...]:
    _require_idle(connection)
    return tuple(
        (require_str(row[0]), require_optional_str(row[1]))
        for row in connection.execute(
            "SELECT chain_id,error_code FROM public.refresh_run_chains "
            "WHERE run_id=%s AND status='FAILED' ORDER BY chain_id",
            (run_id,),
        ).fetchall()
    )


def successful_chains(connection: psycopg.Connection, run_id: UUID) -> tuple[str, ...]:
    _require_idle(connection)
    return tuple(
        require_str(row[0])
        for row in connection.execute(
            "SELECT chain_id FROM public.refresh_run_chains "
            "WHERE run_id=%s AND status='SUCCEEDED' ORDER BY chain_id",
            (run_id,),
        ).fetchall()
    )


def finish_run(connection: psycopg.Connection, owner: RunOwnership, *, abort: bool = False) -> str:
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        run = connection.execute(
            "SELECT status,requested_chains FROM public.refresh_runs WHERE id=%s FOR UPDATE",
            (owner.run_id,),
        ).fetchone()
        if run is None:
            raise RecoveryError("RUN_NOT_FOUND")
        run_status = require_str(run[0])
        if run_status not in ("PENDING", "RUNNING"):
            return run_status
        if run_status != "RUNNING" or tuple(sorted(require_str_list(run[1]))) != owner.chains:
            raise OwnershipError("LEASE_LOST")
        active = tuple(
            chain_id
            for chain_id, state in _states(connection, owner.run_id)
            if state in ("PENDING", "RUNNING")
        )
        if active and not abort:
            raise RecoveryError("UNFINISHED_CHAINS")
        if active:
            leases = connection.execute(
                "SELECT chain_id,owner_token FROM public.chain_leases "
                "WHERE run_id=%s AND chain_id=ANY(%s) ORDER BY chain_id FOR UPDATE",
                (owner.run_id, list(active)),
            ).fetchall()
            if tuple(require_str(lease[0]) for lease in leases) != active or any(
                require_uuid(lease[1]) != owner.token for lease in leases
            ):
                raise OwnershipError("LEASE_LOST")
        now = clock_timestamp(connection)
        if active:
            _fail_unfinished(connection, owner.run_id, now, "WORKER_ABORTED")
        status = _finalize(connection, owner.run_id, now, "WORKER_ABORTED" if active else None)
    return status


def prune_runs(connection: psycopg.Connection) -> tuple[UUID, ...]:
    _require_idle(connection)
    with connection.transaction():
        _timeouts(connection)
        rows = connection.execute(
            "SELECT r.id FROM public.refresh_runs r "
            "WHERE r.status IN ('SUCCEEDED','PARTIAL_FAILED','FAILED') "
            "AND r.finished_at < clock_timestamp()-interval '30 days' "
            "AND NOT EXISTS(SELECT 1 FROM public.chain_leases l WHERE l.run_id=r.id) "
            "AND NOT EXISTS(SELECT 1 FROM public.chains c WHERE c.current_run_id=r.id) "
            "AND NOT EXISTS(SELECT 1 FROM public.products p WHERE p.run_id=r.id) "
            "ORDER BY r.id LIMIT 100 FOR UPDATE OF r SKIP LOCKED"
        ).fetchall()
        ids = tuple(require_uuid(row[0]) for row in rows)
        if ids:
            connection.execute("DELETE FROM public.refresh_runs WHERE id=ANY(%s)", (list(ids),))
    return ids
