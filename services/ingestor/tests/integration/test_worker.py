import gzip
import json
from dataclasses import replace
from datetime import UTC, datetime
from random import Random
from threading import Event

import httpx
import psycopg
import pytest

from ingestor import config
from ingestor.chains import Chain, Feed
from ingestor.cli import main
from ingestor.config import load_settings
from ingestor.embeddings import filtered, worker
from ingestor.embeddings.client import NvidiaEmbedder
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.vector_store import ZillizVectorStore
from ingestor.embeddings.worker import drain
from ingestor.logging import create_logger
from ingestor.normalization import tokenize
from ingestor.providers.stream import SourceError
from ingestor.providers.types import Branch, BranchIdentity, BranchKind, FileKind, PublishedFile
from ingestor.repository.admission import admit_run
from ingestor.repository.embeddings import claim_due, finish_claim, lock_vector_document, reconcile
from ingestor.repository.migrate import apply_migrations, load_migrations
from ingestor.repository.recovery import get_run_status
from ingestor.runs import admission
from ingestor.runs.worker import run_worker

from .conftest import ROOT


class Capture:
    def __init__(self):
        self.records = []
        self.heartbeat_failed = Event()

    def write(self, record):
        self.records.append(record)
        if record["event"] == "lease.heartbeat_failed":
            self.heartbeat_failed.set()

    def flush(self):
        pass


class FixtureProvider:
    source_chain_id = "7290000000000"

    def __init__(
        self,
        chain,
        *,
        action=None,
        listing_error=False,
        close_error=False,
        title="Private fixture product",
    ):
        self.chain, self.action = chain, action
        self.listing_error, self.close_error = listing_error, close_error
        self.downloaded, self.closed = [], False
        self.title = title

    def list_branches(self):
        if self.listing_error:
            raise SourceError("LISTING_FAILED")
        return tuple(
            Branch(BranchIdentity(self.chain, "001", str(i)), BranchKind.PHYSICAL_GROCERY)
            for i in range(3)
        )

    def iter_files(self):
        for branch in self.list_branches():
            yield PublishedFile(
                branch.identity,
                FileKind.PRICE_FULL,
                f"PriceFull{self.source_chain_id}-001-{branch.identity.store_id}.gz",
                "https://source.test/catalog?signature=synthetic-secret",
                datetime(2026, 10, 30, 6, tzinfo=UTC),
            )

    def download(self, ref):
        self.downloaded.append(ref.identity)
        if self.action:
            self.action()
        return gzip.compress(
            (
                f"<Root><ChainId>{self.source_chain_id}</ChainId><SubChainId>001</SubChainId>"
                f"<StoreId>{ref.identity.store_id}</StoreId><Items><Item><ItemCode>007</ItemCode>"
                f"<ItemName>{self.title}</ItemName>"
                f"<ItemPrice>{10 + int(ref.identity.store_id)}</ItemPrice>"
                "<Quantity>60</Quantity><UnitQty>ml</UnitQty><bIsWeighted>0</bIsWeighted>"
                "</Item></Items></Root>"
            ).encode()
        )

    def close(self):
        self.closed = True
        if self.close_error:
            raise RuntimeError("synthetic-private-close-error")


@pytest.fixture
def harness(migration_db):
    apply_migrations(migration_db, load_migrations(ROOT))
    connections = []

    def connect():
        connection = psycopg.connect(migration_db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        connections.append(connection)
        return connection

    return migration_db, connect, connections


def execute(harness, run_id, factory, **kwargs):
    _, connect, connections = harness
    capture = kwargs.pop("capture", Capture())
    result = run_worker(
        run_id,
        execution_id="12345:1",
        settings=kwargs.pop("settings", load_settings({})),
        connection_factory=connect,
        provider_factory=factory,
        logger=create_logger(transport=capture),
        rng=Random(1),
        **kwargs,
    )
    assert all(connection.closed for connection in connections)
    return result, capture


def test_worker_reads_only_authorized_chains_and_runs_full_pipeline(harness):
    db, _, connections = harness
    run = admit_run(db, ("victory", "osher-ad"))
    sources = []

    def factory(chain, settings, deadline, logger):
        assert chain in run.chains and deadline > 0 and logger is not None
        assert db.execute(
            "SELECT status,started_at IS NOT NULL FROM public.refresh_run_chains "
            "WHERE run_id=%s AND chain_id=%s",
            (run.id, chain),
        ).fetchone() == ("RUNNING", True)
        source = FixtureProvider(chain)
        sources.append(source)
        return source

    code, capture = execute(harness, run.id, factory)
    assert code == 0 and len(connections) == 2
    assert all(source.closed and len(source.downloaded) == 3 for source in sources)
    state = get_run_status(db, run.id)
    assert state.status == "SUCCEEDED" and state.github_run_id == "12345:1"
    assert db.execute(
        "SELECT chain_id,item_code,item_price,sample_count FROM public.products ORDER BY chain_id"
    ).fetchall() == [(chain, "007", "11.0000", 3) for chain in run.chains]
    assert db.execute("SELECT count(*) FROM public.chain_leases").fetchone() == (0,)
    assert "Private fixture product" not in str(capture.records)
    assert "synthetic-secret" not in str(capture.records)
    finished = next(record for record in capture.records if record["event"] == "run.finished")
    assert finished["fields"]["failed_chain_count"] == 0
    assert finished["fields"]["failed_chains"] == []


def test_repeat_refresh_keeps_same_barcode_separate_by_market(harness, monkeypatch):
    db, _, _ = harness
    es_chain = Chain("victory-es", "Victory Spain", "ES")
    chains = (*config.CHAINS, es_chain)
    monkeypatch.setattr(config, "CHAINS", chains)
    monkeypatch.setattr(admission, "CHAINS", chains)
    monkeypatch.setattr(config, "FEEDS", (*config.FEEDS, Feed("es-price", es_chain.id, "ES")))
    settings = load_settings({"ENABLED_CHAINS": "victory,victory-es"})
    db.execute(
        "INSERT INTO public.chains(id,display_name,country_code) VALUES (%s,%s,%s)",
        (es_chain.id, es_chain.display_name, es_chain.country_code),
    )

    def refresh():
        run = admit_run(db, settings.enabled_chains)
        code, _ = execute(
            harness, run.id, lambda chain, *_: FixtureProvider(chain), settings=settings
        )
        assert code == 0
        return db.execute(
            "SELECT chain_id, country_code, item_code, item_price, sample_count, document_id "
            "FROM public.products JOIN public.product_embedding_revisions "
            "USING (chain_id,item_code) "
            "WHERE is_current ORDER BY chain_id"
        ).fetchall()

    first = refresh()
    assert [row[:-1] for row in first] == [
        ("victory", "IL", "007", "11.0000", 3),
        ("victory-es", "ES", "007", "11.0000", 3),
    ]
    assert first[0][-1] != first[1][-1]
    services = EmbeddingServices(db)
    services.drain()
    assert {doc_id: row["country_code"] for doc_id, row in services.rows.items()} == {
        first[0][-1]: "IL",
        first[1][-1]: "ES",
    }
    assert db.execute(
        "SELECT country_code, document_id FROM public.ready_product_embeddings "
        "ORDER BY country_code"
    ).fetchall() == [("ES", first[1][-1]), ("IL", first[0][-1])]
    assert refresh() == first
    services.drain()
    assert len(services.batches) == 1
    assert len(services.writes) == 2


def test_retag_resumes_after_refresh_and_audit_detects_wrong_country(harness):
    from ingestor.embeddings.market import audit_countries, retag_country_page

    db, _, _ = harness

    def refresh(title):
        run = admit_run(db, ("victory",))
        provider = FixtureProvider("victory", title=title)
        assert execute(harness, run.id, lambda *_: provider)[0] == 0

    refresh("First title")
    services = EmbeddingServices(db)
    services.drain()
    first_id = next(iter(services.rows))
    saved_vectors = {
        key: value for key, value in services.rows[first_id].items() if key.startswith("vector")
    }
    services.rows[first_id].pop("country_code")

    with httpx.Client(transport=httpx.MockTransport(services)) as http:
        store = ZillizVectorStore(http, "https://zilliz.test", "stub", "products")
        store.validate_schema()
        page = retag_country_page(db, store, after=0, limit=1)
        assert page.next_after == first_id and not page.complete
        assert services.rows[first_id] == {
            "primary_key": first_id,
            "country_code": "IL",
            **saved_vectors,
        }
        assert len(services.batches) == 1

        refresh("Changed title")
        services.drain()
        assert not audit_countries(db, store, page_size=1).passed
        services.cleanup(first_id)
        (current_id,) = services.rows
        assert current_id > first_id
        services.rows[current_id].pop("country_code")

        page = retag_country_page(db, store, after=page.next_after, limit=1)
        assert page.next_after == current_id
        assert retag_country_page(db, store, after=current_id, limit=1).complete
        assert services.rows[current_id]["country_code"] == "IL"
        assert len(services.batches) == 2
        assert audit_countries(db, store, page_size=1).passed

        services.rows[current_id]["country_code"] = "ES"
        audit = audit_countries(db, store, page_size=1)
        assert not audit.passed
        assert audit.markets["IL"]["wrong_country_count"] == 1

        services.failure = "zilliz"
        with pytest.raises(RemoteError, match="ZILLIZ_UNAVAILABLE"):
            retag_country_page(db, store, after=first_id, limit=1)
        services.failure = None
        writes = len(services.writes)
        assert not retag_country_page(db, store, after=first_id, limit=1).updated_count
        assert len(services.writes) == writes
        assert db.execute(
            "SELECT vector_write_unresolved FROM public.product_embedding_revisions "
            "WHERE document_id=%s",
            (current_id,),
        ).fetchone() == (True,)
        assert audit_countries(db, store, page_size=1).passed

        del services.rows[current_id]
        audit = audit_countries(db, store, page_size=1)
        assert not audit.passed
        assert audit.markets["IL"]["missing_count"] == 1


def test_worker_rejects_conflicting_market_without_replacing_catalog(harness, monkeypatch):
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    assert execute(harness, run.id, lambda chain, *_: FixtureProvider(chain))[0] == 0
    previous = db.execute("SELECT * FROM public.products").fetchall()

    monkeypatch.setattr(
        config,
        "CHAINS",
        tuple(replace(c, country_code="ES") if c.id == "victory" else c for c in config.CHAINS),
    )
    monkeypatch.setattr(
        config,
        "FEEDS",
        tuple(replace(f, country_code="ES") if f.id == "victory" else f for f in config.FEEDS),
    )
    run = admit_run(db, ("victory",))
    code, _ = execute(
        harness, run.id, lambda chain, *_: FixtureProvider(chain), settings=load_settings({})
    )
    assert code == 1
    assert db.execute("SELECT * FROM public.products").fetchall() == previous


def test_cli_refresh_without_id_admits_and_publishes_using_worker_role(harness):
    db, connect, connections = harness
    assert (
        main(
            ["refresh"],
            env={
                "DATABASE_URL": "postgresql://synthetic:secret@db.test/db",
                "GITHUB_RUN_ID": "23456",
                "ENABLED_CHAINS": "victory",
            },
            connection_factory=connect,
            provider_factory=lambda chain, *_: FixtureProvider(chain),
            transport=Capture(),
        )
        == 0
    )
    assert db.execute("SELECT status FROM public.refresh_runs").fetchall() == [("SUCCEEDED",)]
    assert db.execute(
        "SELECT chain_id,item_price,sample_count FROM public.products"
    ).fetchall() == [("victory", "11.0000", 3)]
    assert all(connection.closed for connection in connections)


def test_cli_manual_conflict_preserves_existing_run_and_never_opens_provider(harness):
    db, connect, _ = harness
    admit_run(db, ("victory",))

    def forbidden(*_):
        pytest.fail("Conflict must prevent provider access")

    assert (
        main(
            ["refresh"],
            env={
                "DATABASE_URL": "postgresql://synthetic:secret@db.test/db",
                "GITHUB_RUN_ID": "23456",
                "ENABLED_CHAINS": "victory",
            },
            connection_factory=connect,
            provider_factory=forbidden,
            transport=Capture(),
        )
        == 1
    )
    assert db.execute("SELECT count(*) FROM public.refresh_runs").fetchone() == (1,)


def test_source_failure_does_not_prevent_other_chain_from_publishing(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory", "osher-ad"))
    code, capture = execute(
        harness, run.id, lambda chain, *_: FixtureProvider(chain, listing_error=chain == "osher-ad")
    )
    state = get_run_status(db, run.id)
    assert code == 1 and state.status == "PARTIAL_FAILED"
    assert {chain.chain_id: chain.error_code for chain in state.chains} == {
        "osher-ad": "LISTING_FAILED",
        "victory": None,
    }
    assert db.execute("SELECT chain_id FROM public.products").fetchall() == [("victory",)]
    finished = next(record for record in capture.records if record["event"] == "run.finished")
    assert finished["fields"]["failed_chain_count"] == 1
    assert finished["fields"]["failed_chains"] == [
        {"chain_id": "osher-ad", "error_code": "LISTING_FAILED"}
    ]


def test_duplicate_delivery_does_not_construct_source_or_renewal_connection(harness):
    db, _, connections = harness
    run = admit_run(db, ("victory",))
    assert execute(harness, run.id, lambda chain, *_: FixtureProvider(chain))[0] == 0
    before = len(connections)

    def forbidden(*args):
        pytest.fail("duplicate delivery reached source")

    assert execute(harness, run.id, forbidden)[0] == 0
    assert len(connections) == before + 1


def test_cancellation_preserves_published_chain_and_aborts_remaining_work(harness):
    db, _, _ = harness
    run = admit_run(db, ("osher-ad", "victory"))
    cancelled = Event()
    sources = []

    def factory(chain, *_):
        source = FixtureProvider(chain, action=cancelled.set if chain == "victory" else None)
        sources.append(source)
        return source

    code, capture = execute(harness, run.id, factory, cancelled=cancelled)
    assert code == 130 and get_run_status(db, run.id).status == "PARTIAL_FAILED"
    assert db.execute("SELECT chain_id FROM public.products").fetchall() == [("osher-ad",)]
    assert all(source.closed for source in sources)
    assert len(sources[1].downloaded) == 1
    teardown = next(
        record for record in capture.records if record["event"] == "run.teardown_finished"
    )
    assert teardown["fields"]["failed_chain_count"] == 1
    assert teardown["fields"]["failed_chains"] == [
        {"chain_id": "victory", "error_code": "WORKER_ABORTED"}
    ]


def test_heartbeat_database_failure_stops_before_publication(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    capture = Capture()
    source = FixtureProvider("victory", action=lambda: capture.heartbeat_failed.wait(4))

    def factory(*args):
        db.execute(
            "CREATE FUNCTION public.break_heartbeat() RETURNS trigger LANGUAGE plpgsql AS $$ "
            "BEGIN RAISE EXCEPTION 'synthetic-private-database-error'; END $$"
        )
        db.execute(
            "CREATE TRIGGER break_heartbeat BEFORE UPDATE ON public.chain_leases "
            "FOR EACH ROW EXECUTE FUNCTION public.break_heartbeat()"
        )
        return source

    code, _ = execute(
        harness,
        run.id,
        factory,
        capture=capture,
        settings=replace(load_settings({}), heartbeat_seconds=1),
    )
    assert code == 1 and capture.heartbeat_failed.is_set()
    assert len(source.downloaded) == 1 and source.closed
    assert db.execute("SELECT count(*) FROM public.products").fetchone() == (0,)
    assert get_run_status(db, run.id).status == "FAILED"
    assert "synthetic-private" not in str(capture.records)


def test_deadline_is_checked_after_inflight_source_returns(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    now = [0.0]
    source = FixtureProvider("victory", action=lambda: now.__setitem__(0, 2800.0))
    code, capture = execute(harness, run.id, lambda *_: source, clock=lambda: now[0])
    assert code == 1 and len(source.downloaded) == 1 and source.closed
    assert get_run_status(db, run.id).status == "FAILED"
    assert "RUN_DEADLINE_EXCEEDED" in str(capture.records)


def test_cleanup_error_is_visible_and_does_not_discard_valid_catalog(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    code, capture = execute(
        harness, run.id, lambda chain, *_: FixtureProvider(chain, close_error=True)
    )
    assert code == 0 and get_run_status(db, run.id).status == "SUCCEEDED"
    assert any(record["event"] == "provider.close_failed" for record in capture.records)
    assert "synthetic-private" not in str(capture.records)


def test_injected_cli_executes_authorized_run_without_loading_environment_files(harness):
    db, connect, connections = harness
    run = admit_run(db, ("victory",))
    code = main(
        ["refresh", "--run-id", str(run.id)],
        env={
            "DATABASE_URL": "postgresql://unused:synthetic-secret@db.test/db",
            "GITHUB_RUN_ID": "12345",
        },
        provider_factory=lambda chain, *_: FixtureProvider(chain),
        connection_factory=connect,
        transport=Capture(),
    )
    assert code == 0 and get_run_status(db, run.id).status == "SUCCEEDED"
    assert all(connection.closed for connection in connections)


def test_unavailable_authorized_chain_fails_before_source_construction(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def forbidden(*args):
        pytest.fail("disabled chain reached source")

    code, _ = execute(
        harness, run.id, forbidden, settings=load_settings({"ENABLED_CHAINS": "osher-ad"})
    )
    assert code == 1 and get_run_status(db, run.id).status == "FAILED"


def test_keyboard_interrupt_closes_source_and_finalizes_owned_run(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def interrupt():
        raise KeyboardInterrupt

    source = FixtureProvider("victory", action=interrupt)
    code, _ = execute(harness, run.id, lambda *_: source)
    assert code == 130 and source.closed
    assert get_run_status(db, run.id).status == "FAILED"


def test_publication_failure_aborts_run_but_preserves_previously_published_chain(harness):
    db, _, _ = harness
    run = admit_run(db, ("osher-ad", "victory"))
    db.execute(
        "CREATE FUNCTION public.fail_victory() RETURNS trigger LANGUAGE plpgsql AS $$ "
        "BEGIN IF NEW.chain_id='victory' THEN RAISE EXCEPTION 'private-write-error'; "
        "END IF; RETURN NEW; END $$"
    )
    db.execute(
        "CREATE TRIGGER fail_victory BEFORE INSERT ON public.products "
        "FOR EACH ROW EXECUTE FUNCTION public.fail_victory()"
    )
    code, capture = execute(harness, run.id, lambda chain, *_: FixtureProvider(chain))
    assert code == 1 and get_run_status(db, run.id).status == "PARTIAL_FAILED"
    assert db.execute("SELECT chain_id FROM public.products").fetchall() == [("osher-ad",)]
    assert "private-write-error" not in str(capture.records)


def test_cli_handles_sigterm_cooperatively_and_restores_previous_handler(harness):
    import signal

    db, connect, _ = harness
    run = admit_run(db, ("victory",))
    before = signal.getsignal(signal.SIGTERM)

    def terminate():
        signal.getsignal(signal.SIGTERM)(signal.SIGTERM, None)

    code = main(
        ["refresh", "--run-id", str(run.id)],
        env={
            "DATABASE_URL": "postgresql://unused:synthetic-secret@db.test/db",
            "GITHUB_RUN_ID": "12345",
        },
        provider_factory=lambda chain, *_: FixtureProvider(chain, action=terminate),
        connection_factory=connect,
        transport=Capture(),
    )
    assert code == 130 and signal.getsignal(signal.SIGTERM) == before
    assert get_run_status(db, run.id).status == "FAILED"


def test_default_cli_connection_factory_uses_database_url_for_real_worker(harness, monkeypatch):
    from ingestor import cli

    db, _, _ = harness
    run = admit_run(db, ("victory",))
    monkeypatch.setattr(cli, "PublishedProvider", lambda chain, *_: FixtureProvider(chain))
    url = f"postgresql://{db.info.user}@127.0.0.1:{db.info.port}/{db.info.dbname}"
    assert (
        main(
            ["refresh", "--run-id", str(run.id)],
            env={"DATABASE_URL": url, "GITHUB_RUN_ID": "12345"},
            transport=Capture(),
        )
        == 0
    )
    assert get_run_status(db, run.id).status == "SUCCEEDED"


class EmbeddingServices:
    def __init__(self, db, failure=None):
        self.db = db
        self.failure = failure
        self.batches = []
        self.models = []
        self.rows = {}
        self.writes = []
        self.before_write = None

    def __call__(self, request):
        assert self.db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        assert self.db.execute("SELECT count(*) FROM public.chain_leases").fetchone() == (0,)
        body = json.loads(request.content)
        path = request.url.path
        if path == "/v1/embeddings":
            self.batches.append(body["input"])
            self.models.append(body["model"])
            if self.failure == "nvidia":
                return httpx.Response(429, headers={"Retry-After": "20"})
            if self.failure == "input" and (
                len(body["input"]) > 1 or "Invalid" in body["input"][0]
            ):
                return httpx.Response(413)
            data = [{"index": i, "embedding": [1.0] * 2048} for i, _ in enumerate(body["input"])]
            return httpx.Response(200, json={"data": data})
        if path.endswith("/collections/describe"):
            data = {
                "autoId": False,
                "fields": [
                    {"name": "primary_key", "type": "Int64", "autoId": False, "primaryKey": True},
                    {
                        "name": "country_code",
                        "type": "VarChar",
                        "params": [{"key": "max_length", "value": "2"}],
                    },
                    *[
                        {
                            "name": name,
                            "type": "FloatVector",
                            "params": [{"key": "dim", "value": dimension}],
                        }
                        for name, dimension in (("vector2048", "2048"), ("vector768", "768"))
                    ],
                ],
                "indexes": [
                    {"fieldName": name, "indexName": name} for name in ("vector2048", "vector768")
                ],
            }
        elif path.endswith("/indexes/describe"):
            data = [
                {"fieldName": body["indexName"], "indexType": "AUTOINDEX", "metricType": "COSINE"}
            ]
        elif path.endswith("/entities/delete"):
            if self.failure == "delete":
                raise httpx.ReadTimeout("fixture: delete outcome unknown")
            removed = self.rows.pop(int(body["id"]), None)
            data = {"deleteCount": int(removed is not None)}
        elif path.endswith("/entities/get"):
            assert body["consistencyLevel"] == "Strong"
            data = [
                {field: self.rows[key].get(field) for field in body["outputFields"]}
                for key in body["id"]
                if key in self.rows
            ]
        elif path.endswith("/entities/query"):
            country = body["filter"].partition('"')[2].rstrip('"')
            data = [
                {
                    "count(*)": sum(
                        not country or row.get("country_code") == country
                        for row in self.rows.values()
                    )
                }
            ]
        else:
            assert path.endswith("/entities/upsert")
            (row,) = body["data"]
            document = row["primary_key"]
            if self.before_write is not None:
                self.before_write()
            self.writes.append(document)
            if body.get("partialUpdate"):
                self.rows[document].update(row)
            else:
                self.rows[document] = row
            if self.failure == "zilliz":
                raise httpx.ReadTimeout("fixture: write committed before response")
            data = {"upsertCount": 1, "upsertIds": [str(document)]}
        return httpx.Response(200, json={"code": 0, "data": data})

    def drain(self, *, limit=16):
        with httpx.Client(transport=httpx.MockTransport(self)) as http:
            return drain(
                self.db,
                NvidiaEmbedder(http, "stub"),
                ZillizVectorStore(http, "https://zilliz.test", "stub", "products"),
                batch_size=16,
                limit=limit,
            )

    def cleanup(self, document_id):
        with httpx.Client(transport=httpx.MockTransport(self)) as http:
            store = ZillizVectorStore(http, "https://zilliz.test", "stub", "products")
            store.validate_schema()
            return worker.cleanup_retired_vector(self.db, store, document_id)


def test_filtered_backfill_only_sends_matching_names_and_resumes(harness, monkeypatch):
    db, connect, _ = harness
    run = admit_run(db, ("victory",))
    db.execute("DELETE FROM public.chain_leases WHERE run_id=%s", (run.id,))
    for item_code, title, description in (
        ("01", "סוכר חום", None),
        ("02", "קמח וסוכר", None),
        ("03", "סוכריות", "סוכר"),
        ("04", "ביסקוויט", "קמח"),
        ("05", "מים", None),
        ("06", "שמן", None),
    ):
        db.execute(
            "INSERT INTO public.products (chain_id,item_code,item_name,"
            "manufacture_item_description,name_tokens,sample_count,run_id,country_code) "
            "VALUES ('victory',%s,%s,%s,%s,1,%s,'IL')",
            (item_code, title, description, list(tokenize(title)), run.id),
        )
    with db.transaction():
        reconcile(db, "victory", {"05": "מים", "06": "שמן"})
        db.execute(
            "UPDATE public.product_embedding_revisions SET status='ready' WHERE item_code='05'"
        )

    services = EmbeddingServices(db, "nvidia")
    client = httpx.Client
    monkeypatch.setattr(
        filtered.httpx, "Client", lambda **_: client(transport=httpx.MockTransport(services))
    )
    monkeypatch.setattr(filtered, "_PAGE_SIZE", 1)
    args = ["embeddings-backfill-by-name", "--name-terms", "סוכר, קמח, מים, סוכר"]
    database = {"DATABASE_URL": "postgresql://worker@db.test/catalog"}
    env = database | {
        "NVIDIA_NIM_KEY": "stub",
        "ZILLIZ_URI": "https://zilliz.test",
        "ZILLIZ_TOKEN": "stub",
        "ZILLIZ_COLLECTION": "products",
    }
    capture = Capture()
    assert (
        main(args + ["--dry-run"], env=database, connection_factory=connect, transport=capture) == 0
    )
    assert capture.records[-1]["fields"]["matched_count"] == 3
    assert capture.records[-1]["fields"]["ready_count"] == 1
    assert db.execute("SELECT count(*) FROM public.product_embedding_revisions").fetchone() == (2,)
    assert not services.batches
    assert main(args, env=env, connection_factory=connect, transport=capture) == 1
    assert services.batches == [["סוכר חום"]]
    db.execute("UPDATE public.product_embedding_revisions SET next_attempt_at=now()")

    services.failure = None
    assert main(args, env=env, connection_factory=connect, transport=capture) == 0
    assert services.batches == [["סוכר חום"], ["סוכר חום"], ["קמח וסוכר"]]
    assert len(services.rows) == 2
    for row in services.rows.values():
        assert len(row["vector2048"]) == 2048
        assert len(row["vector768"]) == 768
    assert db.execute(
        "SELECT item_code, status FROM public.product_embedding_revisions ORDER BY item_code"
    ).fetchall() == [("01", "ready"), ("02", "ready"), ("05", "ready"), ("06", "pending")]
    assert main(args, env=env, connection_factory=connect, transport=capture) == 0
    assert len(services.batches) == 3
    assert db.execute(
        "SELECT chain_id, item_code, complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, False)

    full_catalog = ["embeddings-backfill-all"]
    clock = 0
    original_drain = filtered.drain

    def drain_until_deadline(*args, **kwargs):
        nonlocal clock
        result = original_drain(*args, **kwargs)
        clock = 60
        return result

    monkeypatch.setattr(filtered, "monotonic", lambda: clock)
    monkeypatch.setattr(filtered, "drain", drain_until_deadline)
    assert (
        main(
            full_catalog + ["--time-budget-seconds", "60"],
            env=env,
            connection_factory=connect,
            transport=capture,
        )
        == filtered.CONTINUE_BACKFILL
    )
    assert services.batches[3:] == [["סוכריות\nסוכר"]]
    assert capture.records[-1]["fields"]["will_continue"]

    monkeypatch.setattr(filtered, "drain", original_drain)
    assert main(full_catalog, env=env, connection_factory=connect, transport=capture) == 0
    assert services.batches[3:] == [["סוכריות\nסוכר"], ["ביסקוויט\nקמח"], ["שמן"]]
    assert capture.records[-1]["fields"]["ready_count"] == 6


@pytest.mark.parametrize("failure", [None, "nvidia", "zilliz"])
def test_embeddings_after_publication_and_resume_follow_same_document_ids(harness, failure):
    db, _, connections = harness
    services = EmbeddingServices(db, failure)
    run = admit_run(db, ("victory", "osher-ad"))
    results = []

    def after_publication():
        assert all(connection.closed for connection in connections)
        results.append(services.drain())
        return 0

    code, _ = execute(
        harness,
        run.id,
        lambda chain, *_: FixtureProvider(chain),
        after_publication=after_publication,
    )
    assert code == 0
    (initial,) = results
    assert initial.claimed == 2
    assert len(services.batches[0]) == 2
    assert len(set(services.batches[0])) == 1
    assert db.execute("SELECT count(*) FROM public.products").fetchone() == (2,)

    if failure:
        assert initial.retry == 2
        assert initial.stopped_for in {"NVIDIA_UNAVAILABLE", "ZILLIZ_UNAVAILABLE"}
        if failure == "nvidia":
            assert db.execute(
                "SELECT bool_and(next_attempt_at > now() + interval '15 seconds') "
                "FROM public.product_embedding_revisions"
            ).fetchone() == (True,)
        assert services.drain().claimed == 0
        db.execute("UPDATE public.product_embedding_revisions SET next_attempt_at=now()")
        services.failure = None
        assert services.drain().ready == 2
    else:
        assert initial.ready == 2

    ready = db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall()
    assert {row[0] for row in ready} == services.rows.keys()
    assert len(ready) == 2
    for row in services.rows.values():
        assert len(row["vector2048"]) == 2048
        assert len(row["vector768"]) == 768
    if failure == "zilliz":
        assert services.writes.count(services.writes[0]) == 2
        assert db.execute(
            "SELECT document_id FROM public.product_embedding_revisions "
            "WHERE vector_write_unresolved"
        ).fetchall() == [(services.writes[0],)]


def test_embedded_input_is_split_and_only_bad_passage_fails(harness):
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"1": "Valid one", "2": "Invalid", "3": "Valid two"})
    services = EmbeddingServices(db, "input")
    result = services.drain()
    assert result.ready == 2 and result.failed == 1
    assert db.execute(
        "SELECT item_code FROM public.product_embedding_revisions WHERE status='failed'"
    ).fetchall() == [("2",)]


def test_claim_skip_locked_expiry_and_lease_token_fencing(harness):
    db, connect, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"1": "First", "2": "Second"})
    with connect() as worker:
        with db.transaction():
            (first_id,) = db.execute(
                "SELECT document_id FROM public.product_embedding_revisions "
                "WHERE item_code='1' FOR UPDATE"
            ).fetchone()
            (second,) = claim_due(worker, 2)
            assert second.document_id != first_id
        (expired,) = claim_due(db, 2, lease_seconds=0)
        (replacement,) = claim_due(worker, 2)
        assert expired.document_id == replacement.document_id == first_id
        assert expired.token != replacement.token
        assert not finish_claim(db, expired, status="ready")
        assert not finish_claim(db, expired, status="pending", delay_seconds=5)
        assert finish_claim(worker, replacement, status="ready")
        assert finish_claim(worker, second, status="ready")


def test_late_upsert_cannot_replace_the_new_revision(harness):
    db, connect, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"001": "Before"})
    (retiring_id,) = db.execute(
        "SELECT document_id FROM public.product_embedding_revisions"
    ).fetchone()
    services = EmbeddingServices(db)

    def replace_during_upsert():
        services.before_write = None
        with connect() as other:
            with lock_vector_document(other, retiring_id) as acquired:
                assert not acquired
            with other.transaction():
                reconcile(other, "victory", {"001": "After"})
            newer = EmbeddingServices(other)
            newer.rows = services.rows
            assert not newer.cleanup(retiring_id)
            assert newer.drain().ready == 1

    services.before_write = replace_during_upsert
    result = services.drain(limit=1)
    assert result.stale == 1
    old, new = db.execute(
        "SELECT document_id, is_current, status FROM public.product_embedding_revisions "
        "ORDER BY document_id"
    ).fetchall()
    assert old[1:] == (False, "pending")
    assert new[1:] == (True, "ready")
    assert old[0] != new[0] and {old[0], new[0]} == services.rows.keys()
    assert services.cleanup(old[0])
    assert set(services.rows) == {new[0]}


def test_retired_revision_with_a_timed_out_write_stays_queued_for_cleanup(harness):
    db, connect, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"001": "Before timeout"})
    with connect() as first:
        services = EmbeddingServices(first, "zilliz")
        assert services.drain().stopped_for == "ZILLIZ_UNAVAILABLE"
    (document_id,) = services.writes
    with db.transaction():
        reconcile(db, "victory", {"001": None})
    with connect() as restarted:
        cleanup = EmbeddingServices(restarted)
        assert not cleanup.cleanup(document_id)
    assert db.execute(
        "SELECT is_current, vector_write_unresolved FROM public.product_embedding_revisions "
        "WHERE document_id=%s",
        (document_id,),
    ).fetchone() == (False, True)


def test_cleanup_retries_after_a_timeout_and_after_confirmed_remote_deletion(harness, monkeypatch):
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"001": "Before deletion"})
    services = EmbeddingServices(db)
    assert services.drain().ready == 1
    (document_id,) = services.writes
    with db.transaction():
        reconcile(db, "victory", {"001": None})
    services.failure = "delete"
    with pytest.raises(RemoteError, match="ZILLIZ_UNAVAILABLE"):
        services.cleanup(document_id)
    assert document_id in services.rows
    services.failure = None

    def interrupted(*args):
        raise RuntimeError("fixture: interrupted after remote deletion")

    with monkeypatch.context() as patch:
        patch.setattr(worker, "delete_retired_revision", interrupted)
        with pytest.raises(RuntimeError, match="interrupted after remote deletion"):
            services.cleanup(document_id)
    assert document_id not in services.rows
    assert db.execute("SELECT document_id FROM public.product_embedding_revisions").fetchone() == (
        document_id,
    )
    assert services.cleanup(document_id)
    assert services.cleanup(document_id)
    assert (
        db.execute("SELECT document_id FROM public.product_embedding_revisions").fetchone() is None
    )


def test_restart_after_acknowledged_upsert_before_database_completion(harness, monkeypatch):
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"001": "Before crash"})
    services = EmbeddingServices(db)

    def interrupted(*args, **kwargs):
        raise RuntimeError("fixture: process stopped before the ready update")

    with monkeypatch.context() as patch:
        patch.setattr(worker, "finish_claim", interrupted)
        with pytest.raises(RuntimeError, match="fixture: process stopped"):
            services.drain()
    assert len(services.rows) == 1
    assert services.drain().claimed == 0
    db.execute("UPDATE public.product_embedding_revisions SET lease_expires_at=now()")
    assert services.drain().ready == 1
    assert len(services.rows) == 1 and len(services.writes) == 2
    assert services.writes[0] == services.writes[1]


def test_failed_post_publication_callback_leaves_refresh_successful(harness):
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def failed():
        raise RuntimeError("private remote details")

    code, capture = execute(
        harness,
        run.id,
        lambda chain, *_: FixtureProvider(chain),
        after_publication=failed,
    )
    assert code == 0
    assert get_run_status(db, run.id).status == "SUCCEEDED"
    assert "embeddings.drain_failed" in str(capture.records)
    assert "private remote details" not in str(capture.records)


def test_backfill_waits_for_concurrent_publication_and_reads_the_new_catalog(harness, monkeypatch):
    from concurrent.futures import ThreadPoolExecutor

    from ingestor.repository import embeddings, publication

    db, _, _ = harness
    initial = admit_run(db, ("victory",))
    code, _ = execute(harness, initial.id, lambda chain, *_: FixtureProvider(chain))
    assert code == 0
    with db.transaction():
        db.execute("UPDATE public.products SET item_name='Old description' WHERE item_code='007'")
        db.execute(
            "INSERT INTO public.products "
            "(chain_id,item_code,item_name,sample_count,run_id,country_code) "
            "VALUES ('victory','000','Removed',1,%s,'IL')",
            (initial.id,),
        )
        reconcile(db, "victory", {"007": "Old description", "000": "Removed"})
    run = admit_run(db, ("victory",))
    publication_locked = Event()
    backfill_started = Event()
    lock = embeddings.lock_catalog

    def hold_publication(connection, chain):
        lock(connection, chain)
        publication_locked.set()
        assert backfill_started.wait(4)

    def track_backfill(connection, chain):
        if chain == "victory":
            backfill_started.set()
        lock(connection, chain)

    monkeypatch.setattr(publication, "lock_catalog", hold_publication)
    monkeypatch.setattr(embeddings, "lock_catalog", track_backfill)

    def do_backfill():
        with psycopg.connect(db.info.dsn, autocommit=True) as connection:
            connection.execute("SET ROLE supermarket_ingestor")
            return embeddings.backfill_page(connection, 10)

    with ThreadPoolExecutor(max_workers=2) as threads:
        catalog = threads.submit(execute, harness, run.id, lambda chain, *_: FixtureProvider(chain))
        assert publication_locked.wait(4)
        backfill = threads.submit(do_backfill)
        assert backfill.result().registered == 0
        assert catalog.result()[0] == 0

    assert db.execute(
        "SELECT item_code,passage FROM public.product_embedding_revisions WHERE is_current"
    ).fetchall() == [("007", "Private fixture product\n60 ml")]


def test_mixed_queue_uses_enrolled_models_and_skips_corrupt_fingerprints(harness):
    from dataclasses import replace

    from ingestor.embeddings.text import CONTRACT

    db, _, _ = harness
    custom = replace(CONTRACT, model="test/custom-embed")
    with db.transaction():
        reconcile(db, "victory", {"01": "Default"})
        reconcile(db, "victory", {"02": "Custom", "03": "Corrupt"}, contract=custom)
        db.execute(
            "UPDATE public.product_embedding_revisions SET fingerprint=repeat('0', 64) "
            "WHERE item_code='03'"
        )

    services = EmbeddingServices(db)
    result = services.drain()

    assert result.ready == 2
    assert result.contract_mismatches == 1
    assert dict(zip(services.models, services.batches, strict=True)) == {
        CONTRACT.model: ["Default"],
        custom.model: ["Custom"],
    }
    assert db.execute(
        "SELECT item_code, status FROM public.product_embedding_revisions ORDER BY item_code"
    ).fetchall() == [("01", "ready"), ("02", "ready"), ("03", "pending")]


def test_backfill_dispatch_resumes_and_restarts_when_scope_or_contract_changes(harness):
    db, connect, _ = harness
    run = admit_run(db, ("victory",))
    for code, title in [
        ("01", "Milk 1"),
        ("02", "Milk 2"),
        ("015", "Whole bread"),
    ]:
        db.execute(
            "INSERT INTO public.products "
            "(chain_id,item_code,item_name,name_tokens,sample_count,run_id,country_code) "
            "VALUES ('victory',%s,%s,%s,1,%s,'IL')",
            (code, title, list(tokenize(title)), run.id),
        )

    def current():
        return dict(
            db.execute(
                "SELECT item_code, document_id FROM public.product_embedding_revisions "
                "WHERE is_current ORDER BY item_code"
            )
        )

    def backfill(terms, revision="2", *, pages="1"):
        return main(
            ["embeddings-backfill", "--pages", pages, "--page-size", "1"],
            env={
                "DATABASE_URL": "postgresql://worker@db.test/catalog",
                "EMBEDDING_BACKFILL_NAME_TERMS": terms,
                "EMBEDDING_PRODUCT_FIELDS": "item_name",
                "EMBEDDING_REVISION": revision,
            },
            connection_factory=connect,
            transport=Capture(),
        )

    assert backfill("milk") == 0
    first = current()
    assert set(first) == {"01"}
    assert backfill("two words") == 2
    assert current() == first
    assert backfill("MILK") == 0
    selected = current()
    assert set(selected) == {"01", "02"}
    assert selected["01"] == first["01"]
    assert backfill("milk") == 0  # Complete the scoped traversal.

    assert backfill("bread") == 0
    with_bread = current()
    assert set(with_bread) == {"01", "02", "015"}
    assert {code: with_bread[code] for code in selected} == selected

    assert backfill("  ", revision="3", pages="10") == 0
    full = current()
    assert set(full) == set(with_bread)
    assert not set(full.values()).intersection(with_bread.values())
    assert backfill("", revision="4") == 0
    assert current()["01"] != full["01"]
    assert current()["02"] == full["02"]


@pytest.mark.parametrize("provider_pause", [False, True])
def test_lifecycle_runs_cleanup_retries_around_embedding(harness, provider_pause):
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"01": "Old milk", "02": "Discontinued", "03": "Old bread"})
        retired = [
            row[0]
            for row in db.execute(
                "SELECT document_id FROM public.product_embedding_revisions ORDER BY document_id"
            )
        ]
        reconcile(db, "victory", {"01": "New milk", "02": None, "03": None})

    events = []
    failures = dict(zip(retired, (1, 2, 3), strict=True))
    services = EmbeddingServices(db, "nvidia" if provider_pause else None)

    def remote(request):
        if request.url.path.endswith("/entities/delete"):
            document = int(json.loads(request.content)["id"])
            events.append(document)
            if failures[document]:
                failures[document] -= 1
                return httpx.Response(503)
        elif request.url.path == "/v1/embeddings":
            events.append("embed")
        return services(request)

    first, second, third = retired
    with httpx.Client(transport=httpx.MockTransport(remote)) as http:
        result = worker.run_embedding_cycle(
            db,
            NvidiaEmbedder(http, "stub"),
            ZillizVectorStore(http, "https://zilliz.test", "stub", "products"),
            batch_size=16,
            limit=None,
            time_budget=60,
        )

    assert events == [first, second, third, first, second, third, "embed", second, third]
    assert result.initial.attempted == 3
    assert result.before_embedding.deleted == 1
    assert result.after_embedding.attempted == 2
    assert result.after_embedding.deleted == 1
    assert result.cleanup_pending == 1
    assert result.drain.ready == int(not provider_pause)
    assert db.execute(
        "SELECT document_id FROM public.product_embedding_revisions WHERE NOT is_current"
    ).fetchall() == [(third,)]


def test_lifecycle_budget_exhaustion_keeps_retired_and_pending_work(harness):
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"01": "Old milk"})
        reconcile(db, "victory", {"01": "New milk"})
    services = EmbeddingServices(db)
    with httpx.Client(transport=httpx.MockTransport(services)) as http:
        result = worker.run_embedding_cycle(
            db,
            NvidiaEmbedder(http, "stub"),
            ZillizVectorStore(http, "https://zilliz.test", "stub", "products"),
            batch_size=16,
            limit=None,
            time_budget=0,
        )
    assert result.initial.attempted == result.drain.claimed == 0
    assert result.cleanup_pending == 1
    assert db.execute(
        "SELECT status FROM public.product_embedding_revisions WHERE is_current"
    ).fetchone() == ("pending",)
    assert not services.batches and not services.writes


def test_cycle_after_refresh_and_scoped_backfill_preserves_ready_mapping(harness):
    from ingestor.embeddings.text import CONTRACT
    from ingestor.repository.embeddings import backfill_page

    db, _, _ = harness
    first = admit_run(db, ("victory",))
    assert execute(harness, first.id, lambda chain, *_: FixtureProvider(chain))[0] == 0
    db.execute(
        "INSERT INTO public.products "
        "(chain_id,item_code,item_name,sample_count,run_id,country_code) "
        "VALUES ('victory','000','Removed',1,%s,'IL')",
        (first.id,),
    )
    with db.transaction():
        reconcile(db, "victory", {"007": "Old product name", "000": "Removed"})

    services = EmbeddingServices(db)
    assert services.drain().ready == 2
    assert len(services.rows) == 2
    old_ids = set(services.rows)
    second = admit_run(db, ("victory",))
    assert execute(harness, second.id, lambda chain, *_: FixtureProvider(chain))[0] == 0

    custom = replace(CONTRACT, model="test/custom-embed", revision=2)
    assert backfill_page(db, 10, name_terms=("fixture",), contract=custom).registered == 1
    assert db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall() == []

    failed_once = False

    def remote(request):
        nonlocal failed_once
        if not failed_once and request.url.path.endswith("/entities/delete"):
            failed_once = True
            return httpx.Response(503)
        return services(request)

    with httpx.Client(transport=httpx.MockTransport(remote)) as http:
        result = worker.run_embedding_cycle(
            db,
            NvidiaEmbedder(http, "stub"),
            ZillizVectorStore(http, "https://zilliz.test", "stub", "products"),
            batch_size=16,
            limit=None,
            time_budget=60,
        )

    assert result.before_embedding.deleted == 1
    assert result.drain.ready == 1 and result.cleanup_pending == 0
    (replacement,) = services.rows
    assert replacement not in old_ids
    assert len(services.rows[replacement]["vector2048"]) == 2048
    assert len(services.rows[replacement]["vector768"]) == 768
    assert services.models[-1] == custom.model
    assert db.execute(
        "SELECT item_code, document_id FROM public.ready_product_embeddings"
    ).fetchall() == [("007", replacement)]
