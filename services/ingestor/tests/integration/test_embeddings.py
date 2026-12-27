import signal
from collections.abc import Callable, Mapping, Sequence
from dataclasses import replace
from datetime import datetime, timedelta
from pathlib import Path
from threading import Barrier, Event, Lock
from uuid import UUID

import httpx
import psycopg
import pytest
from psycopg.errors import InsufficientPrivilege
from psycopg.rows import TupleRow

from ingestor.cli import main
from ingestor.embeddings import worker
from ingestor.embeddings.client import GeminiEmbedder, Vectors
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.text import CONTRACT, EmbeddingContract, document_text
from ingestor.embeddings.vector_store import ZillizVectorStore
from ingestor.logging import create_logger
from ingestor.repository import embeddings
from ingestor.repository.admission import admit_run
from ingestor.repository.embeddings import (
    ClaimedEmbedding,
    claim_due,
    enroll_pilot,
    reconcile,
)
from ingestor.repository.migrate import apply_migrations, load_migrations, rollback_migration
from tests.helpers import as_dict, as_list, dict_field, int_field, json_dict, must, str_field

ROOT = Path(__file__).resolve().parents[4]


class _Capture:
    def __init__(self) -> None:
        self.records: list[Mapping[str, object]] = []

    def write(self, record: Mapping[str, object]) -> None:
        self.records.append(record)

    def flush(self) -> None:
        pass


class _Clock:
    def __init__(self) -> None:
        self.now: float = 0.0
        self.sleeps: list[float] = []

    def monotonic(self) -> float:
        return self.now

    def sleep(self, seconds: float) -> None:
        self.sleeps.append(seconds)
        self.now += seconds


class _StubEmbedder(GeminiEmbedder):
    def __init__(
        self,
        handler: Callable[[Sequence[str], EmbeddingContract], tuple[Vectors, ...]] | None = None,
    ) -> None:
        self._handler = handler
        self.calls: list[tuple[Sequence[str], EmbeddingContract]] = []

    def embed_batch(
        self, passages: Sequence[str], contract: EmbeddingContract = CONTRACT
    ) -> tuple[Vectors, ...]:
        self.calls.append((passages, contract))
        if self._handler is not None:
            return self._handler(passages, contract)
        return (Vectors((1.0,)),) * len(passages)


type _UpsertEntry = tuple[int, str, Vectors | Sequence[float]]


class _StubVectorStore(ZillizVectorStore):
    def __init__(
        self,
        *,
        on_validate: Callable[[], None] | None = None,
        on_upsert: Callable[[Sequence[_UpsertEntry]], None] | None = None,
    ) -> None:
        self._on_validate = on_validate
        self._on_upsert = on_upsert
        self.validate_calls = 0
        self.delete_calls: list[int] = []
        self.upsert_calls: list[list[_UpsertEntry]] = []

    def validate_schema(self) -> None:
        self.validate_calls += 1
        if self._on_validate is not None:
            self._on_validate()

    def upsert_batch(self, entries: Sequence[_UpsertEntry]) -> None:
        batch = list(entries)
        self.upsert_calls.append(batch)
        if self._on_upsert is not None:
            self._on_upsert(batch)

    def delete(self, document_id: int) -> None:
        self.delete_calls.append(document_id)


def _run_backfill(db: psycopg.Connection, *args: str) -> tuple[int, list[Mapping[str, object]]]:
    capture = _Capture()

    def connect() -> psycopg.Connection:
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        return connection

    code = main(
        ["embeddings-backfill", *args],
        env={"DATABASE_URL": "postgresql://worker@db.test/catalog"},
        connection_factory=connect,
        transport=capture,
    )
    return code, capture.records


def _backfill_finished(records: Sequence[Mapping[str, object]]) -> Mapping[str, object]:
    return next(
        record for record in reversed(records) if record["event"] == "embeddings.backfill_finished"
    )


def _seed_products(db: psycopg.Connection, chain_codes: Mapping[str, Sequence[str]]) -> None:
    run = admit_run(db, tuple(chain_codes))
    for chain, codes in chain_codes.items():
        for code in codes:
            db.execute(
                "INSERT INTO public.products "
                "(chain_id,item_code,item_name,quantity,unit_qty,sample_count,run_id,country_code) "
                "VALUES (%s,%s,%s,'1','L',1,%s,'IL')",
                (chain, code, f"Product {code}", run.id),
            )


def _expire_claims(db: psycopg.Connection, *document_ids: int) -> None:
    db.execute(
        "UPDATE public.product_embedding_revisions "
        "SET lease_expires_at=clock_timestamp() - interval '1 second' "
        "WHERE document_id=ANY(%s)",
        (list(document_ids),),
    )


def test_cleanup_migration_only_allows_worker_to_remove_safe_retired_revisions(
    migration_db: psycopg.Connection,
) -> None:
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
    ids: list[int] = []
    for row in db.execute(
        "SELECT document_id FROM public.product_embedding_revisions ORDER BY document_id"
    ):
        assert type(row[0]) is int
        ids.append(row[0])
    retired, uncertain, current = ids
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


def test_pilot_requires_a_duplicate_and_can_claim_only_its_cohort(
    migration_db: psycopg.Connection,
) -> None:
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


def test_begin_vector_writes_marks_only_current_live_claims_and_commits(
    migration_db: psycopg.Connection,
) -> None:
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
    with psycopg.connect(db.info.dsn, autocommit=True) as worker_conn:
        worker_conn.execute("SET ROLE supermarket_ingestor")
        batch = sorted(jobs.values(), key=lambda job: job.document_id, reverse=True)
        assert embeddings.begin_vector_writes(worker_conn, batch) == {live_id: False}

    assert db.execute(
        "SELECT document_id FROM public.product_embedding_revisions WHERE vector_write_unresolved"
    ).fetchall() == [(live_id,)]


def test_finish_vector_writes_preserves_prior_markers_and_only_finishes_live_successes(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))
    passages = {
        code: code for code in ("fresh", "ambiguous", "expired", "reclaimed", "unconfirmed")
    }
    reconcile(db, "victory", passages)
    jobs = {job.passage: job for job in claim_due(db, 10)}

    def states() -> dict[str, tuple[str, bool, UUID | None, datetime | None]]:
        result: dict[str, tuple[str, bool, UUID | None, datetime | None]] = {}
        for row in db.execute(
            "SELECT item_code, status, vector_write_unresolved, lease_token, lease_expires_at "
            "FROM public.product_embedding_revisions"
        ):
            code, status, unresolved, token, expires_at = row
            assert isinstance(code, str)
            assert isinstance(status, str)
            assert isinstance(unresolved, bool)
            assert token is None or isinstance(token, UUID)
            assert expires_at is None or isinstance(expires_at, datetime)
            result[code] = (status, unresolved, token, expires_at)
        return result

    ambiguous = jobs["ambiguous"]
    with psycopg.connect(db.info.dsn, autocommit=True) as first_worker:
        first_worker.execute("SET ROLE supermarket_ingestor")
        assert embeddings.begin_vector_writes(first_worker, (ambiguous,)) == {
            ambiguous.document_id: False
        }
    _expire_claims(db, ambiguous.document_id)
    (jobs["ambiguous"],) = claim_due(db, 1, document_ids=(ambiguous.document_id,))

    with psycopg.connect(db.info.dsn, autocommit=True) as worker_conn:
        worker_conn.execute("SET ROLE supermarket_ingestor")
        batch = sorted(jobs.values(), key=lambda job: job.document_id, reverse=True)
        prior_unresolved = embeddings.begin_vector_writes(worker_conn, batch)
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
        assert embeddings.finish_vector_writes(worker_conn, successes, prior_unresolved) == (2, 2)

    assert states() == {
        **before,
        "fresh": ("ready", False, None, None),
        "ambiguous": ("ready", True, None, None),
    }


def _queue_batch(db: psycopg.Connection, contract: EmbeddingContract = CONTRACT) -> dict[int, str]:
    apply_migrations(db, load_migrations(ROOT))
    reconcile(db, "victory", {"a": "Milk", "b": "Bread", "c": "Eggs"}, contract=contract)
    result: dict[int, str] = {}
    for row in db.execute(
        "SELECT document_id, passage FROM public.product_embedding_revisions ORDER BY document_id"
    ):
        doc_id, passage = row
        assert type(doc_id) is int and isinstance(passage, str)
        result[doc_id] = passage
    return result


def _write_states(db: psycopg.Connection) -> list[TupleRow]:
    return db.execute(
        "SELECT status, vector_write_unresolved, lease_token IS NULL "
        "FROM public.product_embedding_revisions ORDER BY document_id"
    ).fetchall()


def _assert_batch_unlocked(db: psycopg.Connection, document_ids: Sequence[int]) -> None:
    for document_id in document_ids:
        with embeddings.lock_vector_document(db, document_id) as acquired:
            assert acquired


def test_drain_command_upserts_one_sorted_batch(
    migration_db: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = migration_db
    contract = replace(CONTRACT, dimensions=128)
    passages = _queue_batch(db, contract)
    rendered = {document_text(passage, contract): i for i, passage in enumerate(passages.values())}
    vectors = {
        i: [float(index == i) for index in range(contract.dimensions)] for i in rendered.values()
    }
    upserts: list[list[dict[str, object]]] = []

    def respond(request: httpx.Request) -> httpx.Response:
        path = request.url.path
        payload = json_dict(request.content.decode("utf-8"))
        if request.url.host == "gemini.test":
            assert path == f"/custom/v1beta/models/{contract.model}:batchEmbedContents"
            assert request.headers["x-goog-api-key"] == "gemini-stub"
            batch = [as_dict(entry) for entry in as_list(payload["requests"])]
            assert len(batch) == len(passages)
            assert all(entry["outputDimensionality"] == contract.dimensions for entry in batch)
            return httpx.Response(
                200,
                json={
                    "embeddings": [
                        {
                            "values": vectors[
                                rendered[
                                    str_field(
                                        as_dict(as_list(dict_field(entry, "content")["parts"])[0]),
                                        "text",
                                    )
                                ]
                            ]
                        }
                        for entry in batch
                    ]
                },
            )
        assert request.url.host == "zilliz.test"
        data: object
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
            rows = [as_dict(entry) for entry in as_list(payload["data"])]
            upserts.append(rows)
            data = {"upsertCount": len(rows), "upsertIds": [row["primary_key"] for row in rows]}
        return httpx.Response(200, json={"code": 0, "data": data})

    def connect() -> psycopg.Connection:
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        return connection

    client = httpx.Client(transport=httpx.MockTransport(respond))

    def fake_client(**_kwargs: object) -> httpx.Client:
        return client

    def reversed_claim(
        conn: psycopg.Connection,
        limit: int,
        *,
        document_ids: Sequence[int] | None = None,
    ) -> tuple[ClaimedEmbedding, ...]:
        return claim_due(conn, limit, document_ids=document_ids)[::-1]

    begin_calls: list[list[ClaimedEmbedding]] = []
    finish_calls: list[list[ClaimedEmbedding]] = []
    real_begin = worker.begin_vector_writes
    real_finish = worker.finish_vector_writes

    def spy_begin(conn: psycopg.Connection, jobs: Sequence[ClaimedEmbedding]) -> dict[int, bool]:
        begin_calls.append(list(jobs))
        return real_begin(conn, jobs)

    def spy_finish(
        conn: psycopg.Connection,
        jobs: Sequence[ClaimedEmbedding],
        prior_unresolved: Mapping[int, bool],
    ) -> tuple[int, int]:
        finish_calls.append(list(jobs))
        return real_finish(conn, jobs, prior_unresolved)

    monkeypatch.setattr(worker.httpx, "Client", fake_client)
    monkeypatch.setattr(worker, "claim_due", reversed_claim)
    monkeypatch.setattr(worker, "begin_vector_writes", spy_begin)
    monkeypatch.setattr(worker, "finish_vector_writes", spy_finish)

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
    assert len(begin_calls) == 1
    assert len(finish_calls) == 1
    for fence_calls in (begin_calls, finish_calls):
        assert [job.document_id for job in fence_calls[0]] == list(passages)
    assert _write_states(db) == [("ready", False, True)] * len(passages)


def _assert_drain_budget_outcomes(
    db: psycopg.Connection,
    capture: _Capture,
    embedder: _StubEmbedder,
    vector_store: _StubVectorStore,
    connections: Sequence[psycopg.Connection],
    claims: Sequence[tuple[psycopg.Connection, int]],
    *,
    concurrency: int,
    stop_for: str | None,
    limit: int,
    queued: int,
) -> None:
    assert vector_store.validate_calls == 1
    assert len(vector_store.delete_calls) == int(stop_for is None)
    assert len(connections) == (1 if concurrency == 1 else concurrency + 1)
    assert all(connection.closed for connection in connections)
    workers = connections if concurrency == 1 else connections[1:]
    assert {connection for connection, _ in claims} == set(workers)
    claimed_ids = {document_id for _, document_id in claims}
    assert len(claimed_ids) == len(claims) == limit

    result = dict_field(
        next(
            record for record in capture.records if record["event"] == "embeddings.drain_finished"
        ),
        "fields",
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
        assert embedder.calls == []
    upserts = [entry[0] for call in vector_store.upsert_calls for entry in call]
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
    ("concurrency", "stop_for"),
    [(1, None), (4, None), (4, "cancelled"), (4, "deadline"), (4, "schema_error")],
)
def test_drain_command_shares_claim_budget(
    migration_db: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
    concurrency: int,
    stop_for: str | None,
) -> None:
    db = migration_db
    limit, batch_size, queued = 7, 2, 11
    apply_migrations(db, load_migrations(ROOT))
    if stop_for is None:
        reconcile(db, "victory", {"old": "Retired milk"})
    reconcile(db, "victory", {"old": None, **{str(i): f"Product {i}" for i in range(queued)}})
    dsn = db.info.dsn
    connections: list[psycopg.Connection] = []
    claims: list[tuple[psycopg.Connection, int]] = []
    lock = Lock()
    deadline_reached = Event()
    first_batches = concurrency
    short_claim = stop_for is None

    def connect() -> psycopg.Connection:
        connection = psycopg.connect(dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        with lock:
            connections.append(connection)
        return connection

    def record_claim(
        connection: psycopg.Connection,
        count: int,
        *,
        document_ids: Sequence[int] | None = None,
    ) -> tuple[ClaimedEmbedding, ...]:
        nonlocal short_claim
        with lock:
            if short_claim and count == batch_size:
                # Simulate a short SKIP LOCKED selection with additional rows still due.
                count -= 1
                short_claim = False
        jobs = claim_due(connection, count, document_ids=document_ids)
        with lock:
            claims.extend((connection, job.document_id) for job in jobs)
        if stop_for == "schema_error":
            simultaneous_batches.wait(timeout=10)
        return jobs

    def stop_after_claims() -> None:
        if stop_for == "deadline":
            deadline_reached.set()
        if stop_for == "cancelled":
            handler = signal.getsignal(signal.SIGTERM)
            assert callable(handler)
            handler(signal.SIGTERM, None)

    simultaneous_batches = Barrier(concurrency, action=stop_after_claims)

    def embed(passages: Sequence[str], _contract: EmbeddingContract) -> tuple[Vectors, ...]:
        nonlocal first_batches
        with lock:
            first_batches -= 1
            wait_for_peers = first_batches >= 0
        if wait_for_peers:
            simultaneous_batches.wait(timeout=10)
        return (Vectors((1.0,)),) * len(passages)

    def fail_schema() -> None:
        raise RemoteError("ZILLIZ_UNAVAILABLE", http_status=503)

    embedder = _StubEmbedder(embed)
    vector_store = _StubVectorStore(on_validate=fail_schema if stop_for == "schema_error" else None)
    capture = _Capture()

    def make_embedder(*_args: object) -> _StubEmbedder:
        return embedder

    def make_store(*_args: object, **_kwargs: object) -> _StubVectorStore:
        return vector_store

    monkeypatch.setattr(worker, "GeminiEmbedder", make_embedder)
    monkeypatch.setattr(worker, "ZillizVectorStore", make_store)
    monkeypatch.setattr(worker, "claim_due", record_claim)
    monkeypatch.setattr(worker, "monotonic", lambda: 60.0 if deadline_reached.is_set() else 0.0)

    previous_handler = signal.getsignal(signal.SIGTERM)
    exit_code = {"cancelled": 130, "schema_error": 1}.get(stop_for or "", 0)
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
    _assert_drain_budget_outcomes(
        db,
        capture,
        embedder,
        vector_store,
        connections,
        claims,
        concurrency=concurrency,
        stop_for=stop_for,
        limit=limit,
        queued=queued,
    )


@pytest.mark.parametrize(
    ("service", "pools"),
    [
        ("gemini", [(4, 100), (3, 95), (2, 90), (1, 85)]),
        ("zilliz", [(4, 100), (3, 95), (2, 90), (1, 85)]),
        ("gemini", [(1, 1)] * 4),
    ],
)
def test_drain_steps_down_once_per_throttled_pool(
    migration_db: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
    service: str,
    pools: Sequence[tuple[int, int]],
) -> None:
    db = migration_db
    _queue_batch(db)
    reconcile(db, "victory", {"d": "Coffee"})
    clock = _Clock()
    capture = _Capture()
    claims: list[list[tuple[psycopg.Connection, int]]] = [[] for _ in pools]
    connections: list[list[psycopg.Connection]] = [[] for _ in pools]
    barriers = [Barrier(concurrency) for concurrency, _ in pools]
    lock = Lock()
    attempt = 0

    def connect() -> psycopg.Connection:
        connection = psycopg.connect(db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        with lock:
            connections[attempt].append(connection)
        return connection

    def record_claim(
        connection: psycopg.Connection,
        count: int,
        *,
        document_ids: Sequence[int] | None = None,
    ) -> tuple[ClaimedEmbedding, ...]:
        with lock:
            claims[attempt].append((connection, count))
        # Give every worker a row while observing the real reservation size.
        jobs = claim_due(connection, 1, document_ids=document_ids)
        assert len(jobs) == 1
        return jobs

    def throttle_embed(
        _passages: Sequence[str], _contract: EmbeddingContract
    ) -> tuple[Vectors, ...]:
        peer = barriers[attempt].wait(timeout=10)
        retry_after = (7, 3, 0, 100)[attempt] if peer == 0 else 1
        raise RemoteError(
            f"{service.upper()}_UNAVAILABLE", http_status=429, retry_after=retry_after
        )

    def throttle_upsert(_entries: Sequence[_UpsertEntry]) -> None:
        peer = barriers[attempt].wait(timeout=10)
        retry_after = (7, 3, 0, 100)[attempt] if peer == 0 else 1
        raise RemoteError(
            f"{service.upper()}_UNAVAILABLE", http_status=429, retry_after=retry_after
        )

    def assert_requeued() -> None:
        assert db.execute(
            "SELECT bool_and(status = 'pending' AND next_attempt_at <= clock_timestamp() "
            "AND lease_token IS NULL AND lease_expires_at IS NULL) "
            "FROM public.product_embedding_revisions"
        ).fetchone() == (True,)

    def pause(seconds: float) -> None:
        nonlocal attempt
        assert all(connection.closed for connection in connections[attempt])
        assert_requeued()
        clock.sleep(seconds)
        attempt += 1

    embedder = _StubEmbedder(throttle_embed if service == "gemini" else None)
    vector_store = _StubVectorStore(on_upsert=throttle_upsert if service == "zilliz" else None)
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
    for (pool_concurrency, pool_batch_size), workers, claimed in zip(
        pools, connections, claims, strict=True
    ):
        assert len(claimed) == pool_concurrency
        assert {connection for connection, _ in claimed} == (
            set(workers) if pool_concurrency > 1 else {db}
        )
        assert all(count == pool_batch_size for _, count in claimed)
        assert all(connection.closed for connection in workers)
    backoffs = [
        dict_field(r, "fields")
        for r in capture.records
        if r["event"] == "embeddings.rate_limit_backoff"
    ]
    assert [record["backoff_retries"] for record in backoffs] == [1, 2, 3]
    assert [(r["concurrency"], r["batch_size"]) for r in backoffs] == list(pools[1:])
    assert [record["delay_seconds"] for record in backoffs] == clock.sleeps
    attempts = sum(pool_concurrency for pool_concurrency, _ in pools)
    assert (result.claimed, result.ready, result.retry, result.stale) == (attempts, 0, attempts, 0)
    assert result.remote_http_status == 429
    assert result.stopped_for == f"{service.upper()}_UNAVAILABLE"
    assert vector_store.validate_calls == 1
    assert_requeued()
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE vector_write_unresolved"
    ).fetchone() == (4 if service == "zilliz" else 0,)


@pytest.mark.parametrize(
    "stop_for", [None, "cancelled_in_attempt", "cancelled_in_sleep", "deadline"]
)
def test_drain_keeps_successes_and_budget_across_throttling(
    migration_db: psycopg.Connection, stop_for: str | None
) -> None:
    db = migration_db
    _queue_batch(db)
    clock = _Clock()
    cancelled = Event()
    calls: list[str] = []

    def embed(passages: Sequence[str], _contract: EmbeddingContract) -> tuple[Vectors, ...]:
        assert len(passages) == 1
        calls.extend(passages)
        if len(calls) == 2:
            if stop_for == "cancelled_in_attempt":
                cancelled.set()
            raise RemoteError("GEMINI_UNAVAILABLE", http_status=429, retry_after=8)
        return (Vectors((1.0,)),)

    def pause(seconds: float) -> None:
        clock.sleep(seconds)
        if stop_for == "cancelled_in_sleep":
            cancelled.set()

    embedder = _StubEmbedder(embed)
    vector_store = _StubVectorStore()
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


def test_drain_stops_sibling_claims_when_an_in_flight_write_succeeds(
    migration_db: psycopg.Connection, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = migration_db
    _queue_batch(db)
    reconcile(db, "victory", {"d": "Coffee"})
    clock = _Clock()
    writes_in_flight = Barrier(2)
    throttled_claim_released = Event()
    first_pool: list[psycopg.Connection] = []
    saved: list[int] = []

    def connect() -> psycopg.Connection:
        return psycopg.connect(db.info.dsn, autocommit=True)

    def record_claim(
        connection: psycopg.Connection,
        count: int,
        *,
        document_ids: Sequence[int] | None = None,
    ) -> tuple[ClaimedEmbedding, ...]:
        if not clock.sleeps:
            assert not throttled_claim_released.is_set()
            first_pool.append(connection)
        return claim_due(connection, count, document_ids=document_ids)

    finish_claim = worker.finish_claim

    def release(
        connection: psycopg.Connection,
        job: ClaimedEmbedding,
        *,
        status: str,
        delay_seconds: float = 0,
    ) -> bool:
        released = finish_claim(connection, job, status=status, delay_seconds=delay_seconds)
        if not clock.sleeps:
            assert released
            throttled_claim_released.set()
        return released

    def upsert(entries: Sequence[_UpsertEntry]) -> None:
        if not clock.sleeps:
            if writes_in_flight.wait(timeout=10) == 0:
                raise RemoteError("ZILLIZ_UNAVAILABLE", http_status=429)
            assert throttled_claim_released.wait(timeout=10)
        saved.extend(document_id for document_id, _, _ in entries)

    def pause(seconds: float) -> None:
        assert len(first_pool) == 2
        assert all(connection.closed for connection in first_pool)
        assert len(saved) == 1
        clock.sleep(seconds)

    embedder = _StubEmbedder()
    vector_store = _StubVectorStore(on_upsert=upsert)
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


def test_drain_retries_throttled_zilliz_schema(migration_db: psycopg.Connection) -> None:
    db = migration_db
    _queue_batch(db)
    clock = _Clock()
    embedder = _StubEmbedder()
    outcomes = iter([RemoteError("ZILLIZ_UNAVAILABLE", http_status=429), None])

    def validate_once() -> None:
        outcome = next(outcomes)
        if outcome is not None:
            raise outcome

    vector_store = _StubVectorStore(on_validate=validate_once)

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
    assert vector_store.validate_calls == 2
    assert (result.claimed, result.ready, result.retry) == (6, 3, 3)
    assert result.stopped_for is None


@pytest.mark.parametrize("fail_after_upsert", [False, True])
def test_drain_recovers_unfinished_batch(
    migration_db: psycopg.Connection,
    monkeypatch: pytest.MonkeyPatch,
    fail_after_upsert: bool,
) -> None:
    db = migration_db
    passages = _queue_batch(db)
    embedder = _StubEmbedder()
    stored: set[int] = set()
    upsert_attempts = 0

    def upsert(entries: Sequence[_UpsertEntry]) -> None:
        nonlocal upsert_attempts
        upsert_attempts += 1
        assert _write_states(db) == [("pending", True, False)] * len(passages)
        if not fail_after_upsert and upsert_attempts == 1:
            raise RemoteError("ZILLIZ_UNAVAILABLE")
        stored.update(document_id for document_id, _, _ in entries)

    vector_store = _StubVectorStore(on_upsert=upsert)
    with psycopg.connect(db.info.dsn, autocommit=True) as connection:
        connection.execute("SET ROLE supermarket_ingestor")
        if fail_after_upsert:
            finish_calls = 0

            def fail_finish(*_args: object, **_kwargs: object) -> tuple[int, int]:
                nonlocal finish_calls
                finish_calls += 1
                raise RuntimeError("injected finish failure")

            with monkeypatch.context() as patch:
                patch.setattr(worker, "finish_vector_writes", fail_finish)
                with pytest.raises(RuntimeError, match="injected finish failure"):
                    worker.drain(connection, embedder, vector_store, batch_size=len(passages))
            assert finish_calls == 1
            assert stored == set(passages)
        else:
            result = worker.drain(connection, embedder, vector_store, batch_size=len(passages))
            assert result.stopped_for == "ZILLIZ_UNAVAILABLE"
            assert (result.ready, result.retry) == (0, len(passages))
            assert not stored

        assert _write_states(db) == [("pending", True, not fail_after_upsert)] * len(passages)
        _assert_batch_unlocked(db, list(passages))
        if fail_after_upsert:
            _expire_claims(db, *passages)
        else:
            db.execute(
                "UPDATE public.product_embedding_revisions SET next_attempt_at=clock_timestamp()"
            )

        result = worker.drain(connection, embedder, vector_store, batch_size=len(passages))
        assert (result.ready, result.retry, result.stale) == (len(passages), 0, 0)
        assert len(vector_store.upsert_calls) == 2
        assert stored == set(passages)
        assert _write_states(db) == [("ready", True, True)] * len(passages)
        _assert_batch_unlocked(db, list(passages))


@pytest.mark.parametrize("include_live", [False, True])
def test_drain_excludes_contested_and_expired_claims(
    migration_db: psycopg.Connection, include_live: bool
) -> None:
    db = migration_db
    contested, expired, live = _queue_batch(db)
    document_ids = (contested, expired, live) if include_live else (contested, expired)

    def embed(passages: Sequence[str], _contract: EmbeddingContract) -> tuple[Vectors, ...]:
        _expire_claims(db, expired)
        return (Vectors((1.0,)),) * len(passages)

    embedder = _StubEmbedder(embed)
    vector_store = _StubVectorStore()
    with psycopg.connect(db.info.dsn, autocommit=True) as connection:
        connection.execute("SET ROLE supermarket_ingestor")
        with embeddings.lock_vector_document(db, contested) as acquired:
            assert acquired
            before = must(db.execute("SELECT clock_timestamp()").fetchone())[0]
            assert isinstance(before, datetime)
            result = worker.drain(
                connection,
                embedder,
                vector_store,
                batch_size=len(document_ids),
                limit=len(document_ids),
                document_ids=document_ids,
            )
            after, next_attempt, lease = must(
                db.execute(
                    "SELECT clock_timestamp(), next_attempt_at, lease_token "
                    "FROM public.product_embedding_revisions WHERE document_id=%s",
                    (contested,),
                ).fetchone()
            )
            assert isinstance(after, datetime) and isinstance(next_attempt, datetime)
            assert before + timedelta(seconds=1) <= next_attempt <= after + timedelta(seconds=1)
            assert lease is None

        assert (result.ready, result.retry, result.stale) == (int(include_live), 1, 1)
        if include_live:
            assert vector_store.upsert_calls == [[(live, "IL", (1.0,))]]
        else:
            assert vector_store.upsert_calls == []
        _assert_batch_unlocked(db, document_ids)


def test_product_revisions_and_migration_preserve_catalog_contract(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    migrations = load_migrations(ROOT)[:11]
    apply_migrations(db, migrations[:6])
    run = admit_run(db, ("victory", "rami-levy"))
    db.execute(
        "INSERT INTO public.products (chain_id,item_code,item_name,item_price,sample_count,run_id) "
        "VALUES ('victory','001','Milk','10',1,%s),('rami-levy','001','Milk','11',1,%s)",
        (run.id, run.id),
    )

    def catalog() -> tuple[tuple[str, ...], list[TupleRow]]:
        cursor = db.execute("SELECT * FROM public.products ORDER BY chain_id")
        return tuple(column.name for column in must(cursor.description)), cursor.fetchall()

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


def test_backfill_resumes_and_restarts_without_reembedding_ready_rows(
    migration_db: psycopg.Connection,
) -> None:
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


def test_contract_migration_preserves_legacy_revisions_and_blocks_lossy_rollback(
    migration_db: psycopg.Connection,
) -> None:
    from ingestor.embeddings.text import CONTRACT, fingerprint

    db = migration_db
    migrations = load_migrations(ROOT)
    apply_migrations(db, migrations[:9])
    legacy_id = must(
        db.execute(
            "INSERT INTO public.product_embedding_revisions "
            "(chain_id,item_code,passage,fingerprint) "
            "VALUES ('victory','01','Milk',%s) RETURNING document_id",
            (fingerprint("Milk"),),
        ).fetchone()
    )[0]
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


def test_backfill_all_resumes_saved_cursor_beyond_default_pages(
    migration_db: psycopg.Connection,
) -> None:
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
    first = dict_field(_backfill_finished(records), "fields")
    assert int_field(first, "scanned_count") == 4
    assert first["complete"] is False

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT count(*) FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == (7,)
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)
    resumed = dict_field(_backfill_finished(records), "fields")
    assert int_field(resumed, "scanned_count") == 3
    assert resumed["complete"] is True


def test_backfill_all_completes_empty_scope_without_spinning(
    migration_db: psycopg.Connection,
) -> None:
    db = migration_db
    apply_migrations(db, load_migrations(ROOT))

    code, records = _run_backfill(db, "--all", "--page-size", "1")
    assert code == 0
    assert db.execute(
        "SELECT chain_id,item_code,complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, True)
    finished = dict_field(_backfill_finished(records), "fields")
    assert int_field(finished, "scanned_count") == 0
    assert finished["complete"] is True


def test_backfill_all_skips_already_complete_scope(migration_db: psycopg.Connection) -> None:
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
    finished = dict_field(_backfill_finished(records), "fields")
    assert int_field(finished, "scanned_count") == 0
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


def test_backfill_all_conflicts_with_pages() -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["embeddings-backfill", "--all", "--pages", "1"], env={})
    assert exit_info.value.code == 2
