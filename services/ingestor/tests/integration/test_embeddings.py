import json
import signal
from contextlib import closing
from dataclasses import replace
from datetime import timedelta
from pathlib import Path
from threading import Barrier, Event, Lock
from unittest.mock import Mock

import httpx
import psycopg
import pytest
from psycopg.errors import InsufficientPrivilege

from ingestor.cli import main
from ingestor.embeddings import worker
from ingestor.embeddings.client import GeminiEmbedder, Vectors
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.text import CONTRACT, document_text
from ingestor.embeddings.vector_store import ZillizVectorStore
from ingestor.logging import create_logger
from ingestor.repository import embeddings
from ingestor.repository.admission import admit_run
from ingestor.repository.embeddings import claim_due, enroll_pilot, reconcile
from ingestor.repository.migrate import apply_migrations, load_migrations, rollback_migration

ROOT = Path(__file__).resolve().parents[4]


class _Capture:
    def __init__(self):
        self.records = []

    def write(self, record):
        self.records.append(record)

    def flush(self):
        pass


class _Clock:
    def __init__(self):
        self.now = 0
        self.sleeps = []

    def monotonic(self):
        return self.now

    def sleep(self, seconds):
        self.sleeps.append(seconds)
        self.now += seconds


def _run_backfill(db, *args):
    capture = _Capture()

    def connect():
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        return closing(connection)

    code = main(
        ["embeddings-backfill", *args],
        env={"DATABASE_URL": "postgresql://worker@db.test/catalog"},
        connection_factory=connect,
        transport=capture,
    )
    return code, capture.records


def _backfill_finished(records):
    return next(
        record for record in reversed(records) if record["event"] == "embeddings.backfill_finished"
    )


def _seed_products(db, chain_codes):
    run = admit_run(db, tuple(chain_codes))
    for chain, codes in chain_codes.items():
        for code in codes:
            db.execute(
                "INSERT INTO public.products "
                "(chain_id,item_code,item_name,quantity,unit_qty,sample_count,run_id,country_code) "
                "VALUES (%s,%s,%s,'1','L',1,%s,'IL')",
                (chain, code, f"Product {code}", run.id),
            )


def _expire_claims(db, *document_ids):
    db.execute(
        "UPDATE public.product_embedding_revisions "
        "SET lease_expires_at=clock_timestamp() - interval '1 second' "
        "WHERE document_id=ANY(%s)",
        (list(document_ids),),
    )


def test_cleanup_migration_only_allows_worker_to_remove_safe_retired_revisions(migration_db):
    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:8])
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,sample_count,run_id) "
        "VALUES ('victory','01','Milk',1,%s)",
        (run.id,),
    )
    db.execute(
        "INSERT INTO public.product_embedding_revisions "
        "(chain_id,item_code,passage,fingerprint,is_current,status) VALUES "
        "('victory','01','First',repeat('0',64),false,'pending'),"
        "('victory','02','Uncertain',repeat('0',64),false,'pending'),"
        "('victory','01','Milk',repeat('0',64),true,'ready')"
    )
    retired, uncertain, current = [
        row[0]
        for row in db.execute(
            "SELECT document_id FROM public.product_embedding_revisions ORDER BY document_id"
        )
    ]
    assert apply_migrations(db, migrations[:9]) == ("009",)
    db.execute(
        "UPDATE public.product_embedding_revisions SET vector_write_unresolved=true "
        "WHERE document_id=%s",
        (uncertain,),
    )

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_search")
        assert db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall() == [
            (current,)
        ]
        with pytest.raises(InsufficientPrivilege), db.transaction():
            embeddings.delete_retired_revision(db, retired)

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_ingestor")
        with pytest.raises(InsufficientPrivilege), db.transaction():
            db.execute(
                "DELETE FROM public.product_embedding_revisions WHERE document_id=%s", (retired,)
            )
        assert not embeddings.delete_retired_revision(db, current)
        assert not embeddings.delete_retired_revision(db, uncertain)
        assert embeddings.delete_retired_revision(db, retired)
        assert not embeddings.delete_retired_revision(db, retired)

    with pytest.raises(psycopg.errors.RaiseException, match="UNRESOLVED_VECTOR_WRITES"):
        rollback_migration(db, migrations, version="009")
    db.execute(
        "UPDATE public.product_embedding_revisions SET vector_write_unresolved=false "
        "WHERE document_id=%s",
        (uncertain,),
    )
    rollback_migration(db, migrations, version="009")
    assert db.execute(
        "SELECT to_regprocedure('public.delete_retired_embedding_revision(bigint)')"
    ).fetchone() == (None,)
    assert db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall() == [
        (current,)
    ]


def test_pilot_requires_a_duplicate_and_can_claim_only_its_cohort(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    run = admit_run(db, ("victory",))
    db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_name,sample_count,run_id,country_code) "
        "VALUES ('victory','01','Milk',1,%s,'IL')",
        (run.id,),
    )
    with pytest.raises(ValueError, match="COHORT_UNAVAILABLE"):
        enroll_pilot(db)
    db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_name,sample_count,run_id,country_code) "
        "VALUES ('victory','02',' Milk ',1,%s,'IL'),('victory','03',' ',1,%s,'IL')",
        (run.id, run.id),
    )
    cohort, pair = enroll_pilot(db)
    assert len(cohort) == 2
    assert set(cohort) == set(pair)
    with pytest.raises(ValueError, match="QUEUE_NOT_EMPTY"):
        enroll_pilot(db)
    with db.transaction():
        reconcile(db, "victory", {"04": "Bread"})
    jobs = claim_due(db, 64, document_ids=cohort)
    assert {job.document_id for job in jobs} == set(cohort)
    assert [job.passage for job in jobs] == ["Milk", "Milk"]
    assert [job.passage for job in claim_due(db, 64)] == ["Bread"]


def test_begin_vector_writes_marks_only_current_live_claims_and_commits(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    passages = {code: code for code in ("live", "expired", "reclaimed", "retired")}
    reconcile(db, "victory", passages)
    jobs = {job.passage: job for job in claim_due(db, 10)}
    expired_id = jobs["expired"].document_id
    reclaimed_id = jobs["reclaimed"].document_id
    _expire_claims(db, expired_id, reclaimed_id)
    (new_claim,) = claim_due(db, 1, document_ids=(reclaimed_id,))
    assert new_claim.token != jobs["reclaimed"].token
    reconcile(db, "victory", {"retired": "Replacement"})

    live_id = jobs["live"].document_id
    with psycopg.connect(db.info.dsn, autocommit=True) as worker:
        worker.execute("SET ROLE supermarket_ingestor")
        batch = sorted(jobs.values(), key=lambda job: job.document_id, reverse=True)
        assert embeddings.begin_vector_writes(worker, batch) == {live_id: False}

    assert db.execute(
        "SELECT document_id FROM public.product_embedding_revisions WHERE vector_write_unresolved"
    ).fetchall() == [(live_id,)]


def test_finish_vector_writes_preserves_prior_markers_and_only_finishes_live_successes(
    migration_db,
):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    passages = {
        code: code for code in ("fresh", "ambiguous", "expired", "reclaimed", "unconfirmed")
    }
    reconcile(db, "victory", passages)
    jobs = {job.passage: job for job in claim_due(db, 10)}

    def states():
        return {
            code: (status, unresolved, token, expires_at)
            for code, status, unresolved, token, expires_at in db.execute(
                "SELECT item_code, status, vector_write_unresolved, lease_token, lease_expires_at "
                "FROM public.product_embedding_revisions"
            )
        }

    ambiguous = jobs["ambiguous"]
    with psycopg.connect(db.info.dsn, autocommit=True) as first_worker:
        first_worker.execute("SET ROLE supermarket_ingestor")
        assert embeddings.begin_vector_writes(first_worker, (ambiguous,)) == {
            ambiguous.document_id: False
        }
    _expire_claims(db, ambiguous.document_id)
    (jobs["ambiguous"],) = claim_due(db, 1, document_ids=(ambiguous.document_id,))

    with psycopg.connect(db.info.dsn, autocommit=True) as worker:
        worker.execute("SET ROLE supermarket_ingestor")
        batch = sorted(jobs.values(), key=lambda job: job.document_id, reverse=True)
        prior_unresolved = embeddings.begin_vector_writes(worker, batch)
        assert prior_unresolved == {
            job.document_id: code == "ambiguous" for code, job in jobs.items()
        }

        expired_id = jobs["expired"].document_id
        reclaimed_id = jobs["reclaimed"].document_id
        _expire_claims(db, expired_id, reclaimed_id)
        (replacement,) = claim_due(db, 1, document_ids=(reclaimed_id,))
        assert replacement.token != jobs["reclaimed"].token

        before = states()
        assert all(
            status == "pending" and unresolved and token is not None
            for status, unresolved, token, _ in before.values()
        )
        successes = [job for job in batch if job != jobs["unconfirmed"]]
        assert embeddings.finish_vector_writes(worker, successes, prior_unresolved) == (2, 2)

    assert states() == {
        **before,
        "fresh": ("ready", False, None, None),
        "ambiguous": ("ready", True, None, None),
    }


def _queue_batch(db, contract=CONTRACT):
    apply_migrations(db, load_migrations(ROOT))
    reconcile(db, "victory", {"a": "Milk", "b": "Bread", "c": "Eggs"}, contract=contract)
    return dict(
        db.execute(
            "SELECT document_id, passage FROM public.product_embedding_revisions "
            "ORDER BY document_id"
        )
    )


def _write_states(db):
    return db.execute(
        "SELECT status, vector_write_unresolved, lease_token IS NULL "
        "FROM public.product_embedding_revisions ORDER BY document_id"
    ).fetchall()


def _assert_batch_unlocked(db, document_ids):
    for document_id in document_ids:
        with embeddings.lock_vector_document(db, document_id) as acquired:
            assert acquired


def test_drain_command_upserts_one_sorted_batch(migration_db, monkeypatch):
    db = migration_db
    contract = replace(CONTRACT, dimensions=128)
    passages = _queue_batch(db, contract)
    rendered = {document_text(passage, contract): i for i, passage in enumerate(passages.values())}
    vectors = {
        i: [float(index == i) for index in range(contract.dimensions)] for i in rendered.values()
    }
    upserts = []

    def respond(request):
        path = request.url.path
        payload = json.loads(request.content)
        if request.url.host == "gemini.test":
            assert path == f"/custom/v1beta/models/{contract.model}:batchEmbedContents"
            assert request.headers["x-goog-api-key"] == "gemini-stub"
            batch = payload["requests"]
            assert len(batch) == len(passages)
            assert all(entry["outputDimensionality"] == contract.dimensions for entry in batch)
            return httpx.Response(
                200,
                json={
                    "embeddings": [
                        {"values": vectors[rendered[entry["content"]["parts"][0]["text"]]]}
                        for entry in batch
                    ]
                },
            )
        assert request.url.host == "zilliz.test"
        if path.endswith("/collections/describe"):
            data = {
                "autoId": False,
                "fields": [
                    {"name": "primary_key", "type": "Int64", "primaryKey": True, "autoId": False},
                    {"name": "country_code", "type": "VarChar", "params": {"max_length": 2}},
                    {
                        "name": "vector",
                        "type": "FloatVector",
                        "params": [{"key": "dim", "value": contract.dimensions}],
                    },
                ],
                "indexes": [{"fieldName": "vector", "indexName": "vector_idx"}],
            }
        elif path.endswith("/indexes/describe"):
            data = [{"fieldName": "vector", "indexType": "AUTOINDEX", "metricType": "COSINE"}]
        else:
            assert path.endswith("/entities/upsert")
            assert _write_states(db) == [("pending", True, False)] * len(passages)
            for document_id in passages:
                with embeddings.lock_vector_document(db, document_id) as acquired:
                    assert not acquired
            rows = payload["data"]
            upserts.append(rows)
            data = {"upsertCount": len(rows), "upsertIds": [row["primary_key"] for row in rows]}
        return httpx.Response(200, json={"code": 0, "data": data})

    def connect():
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        return connection

    client = httpx.Client(transport=httpx.MockTransport(respond))
    monkeypatch.setattr(worker.httpx, "Client", lambda **kwargs: client)
    monkeypatch.setattr(
        worker, "claim_due", lambda *args, **kwargs: claim_due(*args, **kwargs)[::-1]
    )
    begin = Mock(wraps=worker.begin_vector_writes)
    finish = Mock(wraps=worker.finish_vector_writes)
    monkeypatch.setattr(worker, "begin_vector_writes", begin)
    monkeypatch.setattr(worker, "finish_vector_writes", finish)

    assert (
        main(
            ["embeddings-drain"],
            env={
                "DATABASE_URL": "postgresql://worker@db.test/catalog",
                "EMBEDDING_API_KEY": "gemini-stub",
                "EMBEDDING_BASE_URL": "https://gemini.test/custom/v1beta",
                "EMBEDDING_DIMENSIONS": str(contract.dimensions),
                "ZILLIZ_URI": "https://zilliz.test",
                "ZILLIZ_TOKEN": "zilliz-stub",
                "ZILLIZ_COLLECTION": "products",
            },
            connection_factory=connect,
            transport=_Capture(),
        )
        == 0
    )
    assert upserts == [
        [
            {"primary_key": document_id, "country_code": "IL", "vector": vectors[i]}
            for i, document_id in enumerate(passages)
        ]
    ]
    begin.assert_called_once()
    finish.assert_called_once()
    for fence in (begin, finish):
        assert [job.document_id for job in fence.call_args.args[1]] == list(passages)
    assert _write_states(db) == [("ready", False, True)] * len(passages)


@pytest.mark.parametrize(
    ("concurrency", "stop_for"),
    [(1, None), (4, None), (4, "cancelled"), (4, "deadline"), (4, "schema_error")],
)
def test_drain_command_shares_claim_budget(migration_db, monkeypatch, concurrency, stop_for):
    db = migration_db
    limit, batch_size, queued = 7, 2, 11
    apply_migrations(db, load_migrations(ROOT))
    if stop_for is None:
        reconcile(db, "victory", {"old": "Retired milk"})
    reconcile(db, "victory", {"old": None, **{str(i): f"Product {i}" for i in range(queued)}})
    dsn = db.info.dsn
    connections = []
    claims = []
    lock = Lock()
    deadline_reached = Event()
    first_batches = concurrency
    short_claim = stop_for is None

    def connect():
        connection = psycopg.connect(dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        with lock:
            connections.append(connection)
        return connection

    def record_claim(connection, count, **kwargs):
        nonlocal short_claim
        with lock:
            if short_claim and count == batch_size:
                # Simulate a short SKIP LOCKED selection with additional rows still due.
                count -= 1
                short_claim = False
        jobs = claim_due(connection, count, **kwargs)
        with lock:
            claims.extend((connection, job.document_id) for job in jobs)
        if stop_for == "schema_error":
            simultaneous_batches.wait(timeout=10)
        return jobs

    def stop_after_claims():
        if stop_for == "deadline":
            deadline_reached.set()
        if stop_for == "cancelled":
            handler = signal.getsignal(signal.SIGTERM)
            assert callable(handler)
            handler(signal.SIGTERM, None)

    simultaneous_batches = Barrier(concurrency, action=stop_after_claims)

    def embed(passages, contract):
        nonlocal first_batches
        with lock:
            first_batches -= 1
            wait_for_peers = first_batches >= 0
        if wait_for_peers:
            simultaneous_batches.wait(timeout=10)
        return (Vectors((1.0,)),) * len(passages)

    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.side_effect = embed
    vector_store = Mock(spec=ZillizVectorStore)
    if stop_for == "schema_error":
        vector_store.validate_schema.side_effect = RemoteError(
            "ZILLIZ_UNAVAILABLE", http_status=503
        )
    capture = _Capture()
    monkeypatch.setattr(worker, "GeminiEmbedder", lambda *_: embedder)
    monkeypatch.setattr(worker, "ZillizVectorStore", lambda *_, **__: vector_store)
    monkeypatch.setattr(worker, "claim_due", record_claim)
    monkeypatch.setattr(worker, "monotonic", lambda: 60 if deadline_reached.is_set() else 0)

    previous_handler = signal.getsignal(signal.SIGTERM)
    exit_code = {"cancelled": 130, "schema_error": 1}.get(stop_for, 0)
    assert (
        main(
            ["embeddings-drain", "--limit", str(limit)],
            env={
                "DATABASE_URL": "postgresql://worker@db.test/catalog",
                "EMBEDDING_API_KEY": "gemini-stub",
                "EMBEDDING_BATCH_SIZE": str(batch_size),
                "EMBEDDING_CONCURRENCY": str(concurrency),
                "ZILLIZ_URI": "https://zilliz.test",
                "ZILLIZ_TOKEN": "zilliz-stub",
                "ZILLIZ_COLLECTION": "products",
            },
            connection_factory=connect,
            transport=capture,
        )
        == exit_code
    )
    assert signal.getsignal(signal.SIGTERM) is previous_handler
    vector_store.validate_schema.assert_called_once_with()
    assert vector_store.delete.call_count == int(stop_for is None)
    assert len(connections) == (1 if concurrency == 1 else concurrency + 1)
    assert all(connection.closed for connection in connections)
    workers = connections if concurrency == 1 else connections[1:]
    assert {connection for connection, _ in claims} == set(workers)
    claimed_ids = {document_id for _, document_id in claims}
    assert len(claimed_ids) == len(claims) == limit

    result = next(
        record["fields"]
        for record in capture.records
        if record["event"] == "embeddings.drain_finished"
    )
    ready = limit if stop_for is None else 0
    assert (result["claimed_count"], result["ready_count"], result["retry_count"]) == (
        limit,
        ready,
        limit - ready,
    )
    assert (result["failed_count"], result["stale_count"], result["contract_mismatch_count"]) == (
        0,
        0,
        0,
    )
    if stop_for == "schema_error":
        assert result["error_code"] == "ZILLIZ_UNAVAILABLE"
        embedder.embed_batch.assert_not_called()
    upserts = [
        entry[0] for call in vector_store.upsert_batch.call_args_list for entry in call.args[0]
    ]
    assert len(upserts) == ready
    assert set(upserts) == (claimed_ids if ready else set())
    states = db.execute(
        "SELECT document_id, status, attempts, lease_token IS NULL, lease_expires_at IS NULL "
        "FROM public.product_embedding_revisions"
    ).fetchall()
    assert len(states) == queued
    for document_id, status, attempts, no_token, no_expiry in states:
        assert attempts == int(document_id in claimed_ids)
        assert status == ("ready" if document_id in upserts else "pending")
        assert no_token and no_expiry


@pytest.mark.parametrize(
    ("service", "pools"),
    [
        ("gemini", [(4, 100), (3, 95), (2, 90), (1, 85)]),
        ("zilliz", [(4, 100), (3, 95), (2, 90), (1, 85)]),
        ("gemini", [(1, 1)] * 4),
    ],
)
def test_drain_steps_down_once_per_throttled_pool(migration_db, monkeypatch, service, pools):
    db = migration_db
    _queue_batch(db)
    reconcile(db, "victory", {"d": "Coffee"})
    clock = _Clock()
    capture = _Capture()
    claims = [[] for _ in pools]
    connections = [[] for _ in pools]
    barriers = [Barrier(concurrency) for concurrency, _ in pools]
    lock = Lock()
    attempt = 0

    def connect():
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        with lock:
            connections[attempt].append(connection)
        return connection

    def record_claim(connection, count, **kwargs):
        with lock:
            claims[attempt].append((connection, count))
        # Give every worker a row while observing the real reservation size.
        jobs = claim_due(connection, 1, **kwargs)
        assert len(jobs) == 1
        return jobs

    def throttle(*_):
        peer = barriers[attempt].wait(timeout=10)
        retry_after = (7, 3, 0, 100)[attempt] if peer == 0 else 1
        raise RemoteError(
            f"{service.upper()}_UNAVAILABLE", http_status=429, retry_after=retry_after
        )

    def assert_requeued():
        assert db.execute(
            "SELECT bool_and(status = 'pending' AND next_attempt_at <= clock_timestamp() "
            "AND lease_token IS NULL AND lease_expires_at IS NULL) "
            "FROM public.product_embedding_revisions"
        ).fetchone() == (True,)

    def pause(seconds):
        nonlocal attempt
        assert all(connection.closed for connection in connections[attempt])
        assert_requeued()
        clock.sleep(seconds)
        attempt += 1

    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.side_effect = lambda passages, _: (Vectors((1.0,)),) * len(passages)
    vector_store = Mock(spec=ZillizVectorStore)
    if service == "gemini":
        embedder.embed_batch.side_effect = throttle
    else:
        vector_store.upsert_batch.side_effect = throttle
    monkeypatch.setattr(worker, "claim_due", record_claim)

    concurrency, batch_size = pools[0]
    result = worker.drain(
        db,
        embedder,
        vector_store,
        batch_size=batch_size,
        concurrency=concurrency,
        connect=connect,
        limit=400,
        logger=create_logger(transport=capture),
        clock=clock.monotonic,
        pause=pause,
    )

    assert clock.sleeps == [7, 10, 20]
    for (concurrency, batch_size), workers, claimed in zip(pools, connections, claims, strict=True):
        assert len(claimed) == concurrency
        assert {connection for connection, _ in claimed} == (
            set(workers) if concurrency > 1 else {db}
        )
        assert all(count == batch_size for _, count in claimed)
        assert all(connection.closed for connection in workers)
    backoffs = [
        r["fields"] for r in capture.records if r["event"] == "embeddings.rate_limit_backoff"
    ]
    assert [record["backoff_retries"] for record in backoffs] == [1, 2, 3]
    assert [(r["concurrency"], r["batch_size"]) for r in backoffs] == pools[1:]
    assert [record["delay_seconds"] for record in backoffs] == clock.sleeps
    attempts = sum(concurrency for concurrency, _ in pools)
    assert (result.claimed, result.ready, result.retry, result.stale) == (attempts, 0, attempts, 0)
    assert result.remote_http_status == 429
    assert result.stopped_for == f"{service.upper()}_UNAVAILABLE"
    vector_store.validate_schema.assert_called_once_with()
    assert_requeued()
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE vector_write_unresolved"
    ).fetchone() == (4 if service == "zilliz" else 0,)


@pytest.mark.parametrize(
    "stop_for", [None, "cancelled_in_attempt", "cancelled_in_sleep", "deadline"]
)
def test_drain_keeps_successes_and_budget_across_throttling(migration_db, stop_for):
    db = migration_db
    _queue_batch(db)
    clock = _Clock()
    cancelled = Event()
    calls = []

    def embed(passages, _):
        assert len(passages) == 1
        calls.extend(passages)
        if len(calls) == 2:
            if stop_for == "cancelled_in_attempt":
                cancelled.set()
            raise RemoteError("GEMINI_UNAVAILABLE", http_status=429, retry_after=8)
        return (Vectors((1.0,)),)

    def pause(seconds):
        clock.sleep(seconds)
        if stop_for == "cancelled_in_sleep":
            cancelled.set()

    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.side_effect = embed
    vector_store = Mock(spec=ZillizVectorStore)
    result = worker.drain(
        db,
        embedder,
        vector_store,
        batch_size=1,
        limit=2,
        time_budget=2 if stop_for == "deadline" else 60,
        cancelled=cancelled.is_set,
        logger=create_logger(transport=_Capture()),
        clock=clock.monotonic,
        pause=pause,
    )

    assert (
        sum(clock.sleeps)
        == {
            None: 8,
            "cancelled_in_attempt": 0,
            "cancelled_in_sleep": 0.25,
            "deadline": 2,
        }[stop_for]
    )
    ready = 2 if stop_for is None else 1
    assert (result.claimed, result.ready, result.retry) == (ready + 1, ready, 1)
    assert result.remote_http_status == (429 if stop_for else None)
    assert len(calls) == ready + 1
    assert calls[0] not in calls[1:]
    assert db.execute(
        "SELECT status, count(*) FROM public.product_embedding_revisions "
        "WHERE lease_token IS NULL GROUP BY status ORDER BY status"
    ).fetchall() == [("pending", 3 - ready), ("ready", ready)]


def test_drain_stops_sibling_claims_when_an_in_flight_write_succeeds(migration_db, monkeypatch):
    db = migration_db
    _queue_batch(db)
    reconcile(db, "victory", {"d": "Coffee"})
    clock = _Clock()
    writes_in_flight = Barrier(2)
    throttled_claim_released = Event()
    first_pool = []
    saved = []

    def connect():
        return psycopg.connect(db.info.dsn, autocommit=True)

    def record_claim(connection, count, **kwargs):
        if not clock.sleeps:
            assert not throttled_claim_released.is_set()
            first_pool.append(connection)
        return claim_due(connection, count, **kwargs)

    finish_claim = worker.finish_claim

    def release(connection, job, **kwargs):
        released = finish_claim(connection, job, **kwargs)
        if not clock.sleeps:
            assert released
            throttled_claim_released.set()
        return released

    def upsert(entries):
        if not clock.sleeps:
            if writes_in_flight.wait(timeout=10) == 0:
                raise RemoteError("ZILLIZ_UNAVAILABLE", http_status=429)
            assert throttled_claim_released.wait(timeout=10)
        saved.extend(document_id for document_id, _, _ in entries)

    def pause(seconds):
        assert len(first_pool) == 2
        assert all(connection.closed for connection in first_pool)
        assert len(saved) == 1
        clock.sleep(seconds)

    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.side_effect = lambda passages, _: (Vectors((1.0,)),) * len(passages)
    vector_store = Mock(spec=ZillizVectorStore)
    vector_store.upsert_batch.side_effect = upsert
    monkeypatch.setattr(worker, "claim_due", record_claim)
    monkeypatch.setattr(worker, "finish_claim", release)

    result = worker.drain(
        db,
        embedder,
        vector_store,
        batch_size=1,
        concurrency=2,
        connect=connect,
        limit=3,
        logger=create_logger(transport=_Capture()),
        clock=clock.monotonic,
        pause=pause,
    )

    assert clock.sleeps == [5]
    assert len(saved) == len(set(saved)) == 3
    assert (result.claimed, result.ready, result.retry) == (4, 3, 1)
    assert result.stopped_for is None


def test_drain_retries_throttled_zilliz_schema(migration_db):
    db = migration_db
    _queue_batch(db)
    clock = _Clock()
    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.side_effect = lambda passages, _: (Vectors((1.0,)),) * len(passages)
    vector_store = Mock(spec=ZillizVectorStore)
    vector_store.validate_schema.side_effect = [
        RemoteError("ZILLIZ_UNAVAILABLE", http_status=429),
        None,
    ]

    result = worker.drain(
        db,
        embedder,
        vector_store,
        batch_size=3,
        limit=3,
        logger=create_logger(transport=_Capture()),
        clock=clock.monotonic,
        pause=clock.sleep,
    )

    assert clock.sleeps == [5]
    assert vector_store.validate_schema.call_count == 2
    assert (result.claimed, result.ready, result.retry) == (6, 3, 3)
    assert result.stopped_for is None


@pytest.mark.parametrize("fail_after_upsert", [False, True])
def test_drain_recovers_unfinished_batch(migration_db, monkeypatch, fail_after_upsert):
    db = migration_db
    passages = _queue_batch(db)
    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.return_value = (Vectors((1.0,)),) * len(passages)
    vector_store = Mock(spec=ZillizVectorStore)
    stored = set()

    def upsert(entries):
        assert _write_states(db) == [("pending", True, False)] * len(passages)
        if not fail_after_upsert and vector_store.upsert_batch.call_count == 1:
            raise RemoteError("ZILLIZ_UNAVAILABLE")
        stored.update(document_id for document_id, _, _ in entries)

    vector_store.upsert_batch.side_effect = upsert
    with psycopg.connect(db.info.dsn, autocommit=True) as connection:
        connection.execute("SET ROLE supermarket_ingestor")
        if fail_after_upsert:
            finish = Mock(side_effect=RuntimeError("injected finish failure"))
            with monkeypatch.context() as patch:
                patch.setattr(worker, "finish_vector_writes", finish)
                with pytest.raises(RuntimeError, match="injected finish failure"):
                    worker.drain(connection, embedder, vector_store, batch_size=len(passages))
            finish.assert_called_once()
            assert stored == set(passages)
        else:
            result = worker.drain(connection, embedder, vector_store, batch_size=len(passages))
            assert result.stopped_for == "ZILLIZ_UNAVAILABLE"
            assert (result.ready, result.retry) == (0, len(passages))
            assert not stored

        assert _write_states(db) == [("pending", True, not fail_after_upsert)] * len(passages)
        _assert_batch_unlocked(db, passages)
        if fail_after_upsert:
            _expire_claims(db, *passages)
        else:
            db.execute(
                "UPDATE public.product_embedding_revisions SET next_attempt_at=clock_timestamp()"
            )

        result = worker.drain(connection, embedder, vector_store, batch_size=len(passages))
        assert (result.ready, result.retry, result.stale) == (len(passages), 0, 0)
        assert vector_store.upsert_batch.call_count == 2
        assert stored == set(passages)
        assert _write_states(db) == [("ready", True, True)] * len(passages)
        _assert_batch_unlocked(db, passages)


@pytest.mark.parametrize("include_live", [False, True])
def test_drain_excludes_contested_and_expired_claims(migration_db, include_live):
    db = migration_db
    contested, expired, live = _queue_batch(db)
    document_ids = (contested, expired, live) if include_live else (contested, expired)

    def embed(passages, contract):
        _expire_claims(db, expired)
        return (Vectors((1.0,)),) * len(passages)

    embedder = Mock(spec=GeminiEmbedder)
    embedder.embed_batch.side_effect = embed
    vector_store = Mock(spec=ZillizVectorStore)
    with psycopg.connect(db.info.dsn, autocommit=True) as connection:
        connection.execute("SET ROLE supermarket_ingestor")
        with embeddings.lock_vector_document(db, contested) as acquired:
            assert acquired
            (before,) = db.execute("SELECT clock_timestamp()").fetchone()
            result = worker.drain(
                connection,
                embedder,
                vector_store,
                batch_size=len(document_ids),
                limit=len(document_ids),
                document_ids=document_ids,
            )
            after, next_attempt, lease = db.execute(
                "SELECT clock_timestamp(), next_attempt_at, lease_token "
                "FROM public.product_embedding_revisions WHERE document_id=%s",
                (contested,),
            ).fetchone()
            assert before + timedelta(seconds=1) <= next_attempt <= after + timedelta(seconds=1)
            assert lease is None

        assert (result.ready, result.retry, result.stale) == (int(include_live), 1, 1)
        if include_live:
            vector_store.upsert_batch.assert_called_once_with([(live, "IL", (1.0,))])
        else:
            vector_store.upsert_batch.assert_not_called()
        _assert_batch_unlocked(db, document_ids)


def test_product_revisions_and_migration_preserve_catalog_contract(migration_db):
    db = migration_db
    migrations = load_migrations(ROOT)[:11]
    apply_migrations(db, migrations[:6])
    run = admit_run(db, ("victory", "rami-levy"))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,item_price,sample_count,run_id) "
        "VALUES ('victory','001','Milk','10',1,%s),('rami-levy','001','Milk','11',1,%s)",
        (run.id, run.id),
    )

    def catalog():
        cursor = db.execute("SELECT * FROM public.products ORDER BY chain_id")
        return tuple(column.name for column in cursor.description), cursor.fetchall()

    original = catalog()
    assert apply_migrations(db, migrations) == ("007", "008", "009", "010", "011")
    assert catalog() == original

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_ingestor")
        reconcile(db, "victory", {"001": "Milk"})
        reconcile(db, "rami-levy", {"001": "Milk"})
        db.execute("UPDATE public.product_embedding_revisions SET status='ready'")

    with db.transaction():
        db.execute("SET LOCAL ROLE supermarket_search")
        first, second = db.execute(
            "SELECT document_id, chain_id, item_code FROM public.ready_product_embeddings "
            "ORDER BY chain_id"
        ).fetchall()
        assert first[1:] == ("rami-levy", "001")
        assert second[1:] == ("victory", "001")
        assert first[0] != second[0]
        with (
            pytest.raises(InsufficientPrivilege),
            db.transaction(),
        ):
            db.execute("SELECT passage FROM public.product_embedding_revisions")

    with db.transaction():
        reconcile(db, "victory", {"001": "Milk"})
        assert db.execute("SELECT count(*) FROM public.product_embedding_revisions").fetchone() == (
            2,
        )
        reconcile(db, "victory", {"001": "Whole milk"})

    assert db.execute("SELECT * FROM public.ready_product_embeddings").fetchall() == [first]
    revisions = db.execute(
        "SELECT document_id, is_current, status FROM public.product_embedding_revisions "
        "WHERE chain_id='victory' ORDER BY document_id"
    ).fetchall()
    old, new = revisions
    assert old == (second[0], False, "ready")
    assert new[0] not in (first[0], second[0])
    assert new[1:] == (True, "pending")
    for version in ("011", "010", "009", "008", "007"):
        rollback_migration(db, migrations, version=version)
    assert db.execute("SELECT to_regclass('public.ready_product_embeddings')").fetchone() == (None,)
    assert db.execute("SELECT to_regclass('public.product_embedding_revisions')").fetchone() == (
        None,
    )
    assert catalog() == original


def test_backfill_resumes_and_restarts_without_reembedding_ready_rows(migration_db):
    from ingestor.repository.embeddings import BackfillPage, backfill_page, queue_counts

    db = migration_db
    migrations = load_migrations(ROOT)[:12]
    apply_migrations(db, migrations[:11])
    run = admit_run(db, ("victory", "rami-levy"))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,quantity,unit_qty,"
        "sample_count,run_id) VALUES "
        "('rami-levy','001','Milk','01.50','L',1,%s),"
        "('victory','002','   ','1','L',1,%s),"
        "('victory','003','Milk','01.50','L',1,%s)",
        (run.id, run.id, run.id),
    )
    apply_migrations(db, migrations)

    with db.transaction():
        db.execute(
            "CREATE FUNCTION public.block_cursor() RETURNS trigger LANGUAGE plpgsql "
            "AS $$ BEGIN RAISE EXCEPTION 'fixture cursor failure'; END $$"
        )
        db.execute(
            "CREATE TRIGGER block_cursor BEFORE UPDATE ON public.product_embedding_backfill "
            "FOR EACH ROW EXECUTE FUNCTION public.block_cursor()"
        )
    with pytest.raises(psycopg.errors.RaiseException, match="fixture cursor failure"):
        backfill_page(db, 1)
    assert queue_counts(db)["pending"] == 0
    db.execute("DROP TRIGGER block_cursor ON public.product_embedding_backfill")

    with psycopg.connect(db.info.dsn, autocommit=True) as first:
        first.execute("SET ROLE supermarket_ingestor")
        assert backfill_page(first, 1) == BackfillPage(1, 1, 1)

    with psycopg.connect(db.info.dsn, autocommit=True) as resumed:
        resumed.execute("SET ROLE supermarket_ingestor")
        assert backfill_page(resumed, 1) == BackfillPage(1, 0, 0)
        assert backfill_page(resumed, 1) == BackfillPage(1, 1, 1)
        assert backfill_page(resumed, 1).complete
        assert backfill_page(resumed, 1).complete
        resumed.execute("UPDATE public.product_embedding_revisions SET status='ready'")
        assert queue_counts(resumed) == {"pending": 0, "ready": 2, "failed": 0, "superseded": 0}
        assert backfill_page(resumed, 3, restart=True) == BackfillPage(1, 1, 0)
        assert backfill_page(resumed, 3) == BackfillPage(2, 1, 0)
        assert claim_due(resumed, 16) == ()
    rollback_migration(db, migrations, version="012")
    rollback_migration(db, migrations, version="011")
    rollback_migration(db, migrations, version="010")
    rollback_migration(db, migrations, version="009")
    rollback_migration(db, migrations, version="008")
    assert db.execute("SELECT to_regclass('public.product_embedding_backfill')").fetchone() == (
        None,
    )
    assert queue_counts(db)["ready"] == 2


def test_contract_migration_preserves_legacy_revisions_and_blocks_lossy_rollback(migration_db):
    from dataclasses import replace

    from ingestor.embeddings.text import CONTRACT, fingerprint

    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:9])
    legacy_id = db.execute(
        "INSERT INTO public.product_embedding_revisions (chain_id,item_code,passage,fingerprint) "
        "VALUES ('victory','01','Milk',%s) RETURNING document_id",
        (fingerprint("Milk"),),
    ).fetchone()[0]
    assert apply_migrations(db, migrations[:10]) == ("010",)
    assert db.execute(
        "SELECT contract FROM public.product_embedding_revisions WHERE document_id=%s",
        (legacy_id,),
    ).fetchone() == (None,)

    custom = replace(CONTRACT, revision=2)
    assert reconcile(db, "victory", {"02": "Cream"}, contract=custom) == 1
    with pytest.raises(psycopg.errors.RaiseException, match="CUSTOM_EMBEDDING_CONTRACTS_PRESENT"):
        rollback_migration(db, migrations, version="010")
    assert apply_migrations(db, migrations[:14]) == ("011", "012", "013", "014")
    legacy_job, custom_job = sorted(claim_due(db, 10), key=lambda job: job.document_id)
    assert legacy_job.document_id == legacy_id
    assert legacy_job.contract == CONTRACT
    assert custom_job.contract == custom
    assert apply_migrations(db, migrations) == ("015",)
    assert claim_due(db, 10) == ()


def test_backfill_all_resumes_saved_cursor_beyond_default_pages(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    _seed_products(db, {"victory": [f"{number:02d}" for number in range(1, 8)]})

    code, records = _run_backfill(db, "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == (4,)
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == ("victory", "04", False)
    first = _backfill_finished(records)["fields"]
    assert first["scanned_count"] == 4
    assert first["complete"] is False

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == (7,)
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)
    resumed = _backfill_finished(records)["fields"]
    assert resumed["scanned_count"] == 3
    assert resumed["complete"] is True


def test_backfill_all_completes_empty_scope_without_spinning(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)
    finished = _backfill_finished(records)["fields"]
    assert finished["scanned_count"] == 0
    assert finished["complete"] is True


def test_backfill_all_skips_already_complete_scope(migration_db):
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    _seed_products(db, {"victory": ["01", "02"]})
    assert _run_backfill(db, "--all", "--page-size", "1")[0] == 0
    before = db.execute(
        "SELECT document_id,item_code FROM public.product_embedding_revisions ORDER BY item_code"
    ).fetchall()
    assert len(before) == 2

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    finished = _backfill_finished(records)["fields"]
    assert finished["scanned_count"] == 0
    assert finished["complete"] is True
    assert (
        db.execute(
            "SELECT document_id,item_code FROM public.product_embedding_revisions "
            "ORDER BY item_code"
        ).fetchall()
        == before
    )
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)


def test_backfill_all_conflicts_with_pages():
    with pytest.raises(SystemExit) as exit_info:
        main(["embeddings-backfill", "--all", "--pages", "1"], env={})
    assert exit_info.value.code == 2
