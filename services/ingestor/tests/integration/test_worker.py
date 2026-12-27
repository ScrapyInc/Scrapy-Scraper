import gzip
from collections.abc import Callable, Iterator, Mapping
from dataclasses import replace
from datetime import UTC, datetime
from threading import Event
from time import monotonic
from uuid import UUID

import httpx
import psycopg
import pytest
from psycopg.rows import TupleRow

from ingestor import config
from ingestor.chains import Chain, Feed
from ingestor.cli import main
from ingestor.config import Settings, load_settings
from ingestor.embeddings import filtered, worker
from ingestor.embeddings.client import GeminiEmbedder
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.text import GEMINI_2_DOCUMENT_PREFIX
from ingestor.embeddings.vector_store import ZillizVectorStore
from ingestor.embeddings.worker import DrainResult, drain
from ingestor.logging import create_logger
from ingestor.logging.types import Logger
from ingestor.normalization import tokenize
from ingestor.providers.stream import SourceError
from ingestor.providers.types import (
    Branch,
    BranchIdentity,
    BranchKind,
    FileKind,
    PublishedFile,
)
from ingestor.repository.admission import admit_run
from ingestor.repository.embeddings import (
    BackfillPage,
    claim_due,
    finish_claim,
    lock_vector_document,
    reconcile,
)
from ingestor.repository.migrate import apply_migrations, load_migrations
from ingestor.repository.recovery import get_run_status
from ingestor.runs import admission
from ingestor.runs.worker import ConnectionFactory, ProviderFactory, run_worker
from tests.helpers import (
    SeededRng,
    as_dict,
    as_list,
    dict_field,
    int_field,
    json_dict,
    must,
    str_field,
)

from .conftest import ROOT


class Capture:
    def __init__(self) -> None:
        self.records: list[Mapping[str, object]] = []
        self.heartbeat_failed = Event()

    def write(self, record: Mapping[str, object]) -> None:
        self.records.append(record)
        if record["event"] == "lease.heartbeat_failed":
            self.heartbeat_failed.set()

    def flush(self) -> None:
        pass


class FixtureProvider:
    source_chain_id = "7290000000000"

    def __init__(
        self,
        chain: str,
        *,
        action: Callable[[], object] | None = None,
        listing_error: bool = False,
        close_error: bool = False,
        title: str = "Private fixture product",
    ) -> None:
        self.chain, self.action = chain, action
        self.listing_error, self.close_error = listing_error, close_error
        self.downloaded: list[BranchIdentity] = []
        self.closed = False
        self.title = title

    def list_branches(self) -> tuple[Branch, ...]:
        if self.listing_error:
            raise SourceError("LISTING_FAILED")
        return tuple(
            Branch(BranchIdentity(self.chain, "001", str(i)), BranchKind.PHYSICAL_GROCERY)
            for i in range(3)
        )

    def iter_files(self) -> Iterator[PublishedFile]:
        for branch in self.list_branches():
            yield PublishedFile(
                branch.identity,
                FileKind.PRICE_FULL,
                f"PriceFull{self.source_chain_id}-001-{branch.identity.store_id}.gz",
                "https://source.test/catalog?signature=synthetic-secret",
                datetime(2026, 10, 30, 6, tzinfo=UTC),
            )

    def download(self, file: PublishedFile) -> bytes:
        self.downloaded.append(file.identity)
        if self.action:
            self.action()
        return gzip.compress(
            (
                f"<Root><ChainId>{self.source_chain_id}</ChainId><SubChainId>001</SubChainId>"
                f"<StoreId>{file.identity.store_id}</StoreId><Items><Item><ItemCode>007</ItemCode>"
                f"<ItemName>{self.title}</ItemName>"
                f"<ItemPrice>{10 + int(file.identity.store_id)}</ItemPrice>"
                "<Quantity>60</Quantity><UnitQty>ml</UnitQty><bIsWeighted>0</bIsWeighted>"
                "</Item></Items></Root>"
            ).encode()
        )

    def close(self) -> None:
        self.closed = True
        if self.close_error:
            raise RuntimeError("synthetic-private-close-error")


type _Harness = tuple[psycopg.Connection, ConnectionFactory, list[psycopg.Connection]]


@pytest.fixture
def harness(migration_db: psycopg.Connection) -> _Harness:
    apply_migrations(migration_db, load_migrations(ROOT))
    connections: list[psycopg.Connection] = []

    def connect() -> psycopg.Connection:
        connection = psycopg.connect(migration_db.info.dsn, autocommit=True)
        connection.execute("SET ROLE supermarket_ingestor")
        connections.append(connection)
        return connection

    return migration_db, connect, connections


def execute(
    harness: _Harness,
    run_id: UUID,
    factory: ProviderFactory,
    *,
    capture: Capture | None = None,
    settings: Settings | None = None,
    cancelled: Event | None = None,
    clock: Callable[[], float] = monotonic,
    after_publication: Callable[[], int] | None = None,
) -> tuple[int, Capture]:
    _, connect, connections = harness
    active_capture = Capture() if capture is None else capture
    result = run_worker(
        run_id,
        execution_id="12345:1",
        settings=load_settings({}) if settings is None else settings,
        connection_factory=connect,
        provider_factory=factory,
        logger=create_logger(transport=active_capture),
        rng=SeededRng(1),
        cancelled=cancelled,
        clock=clock,
        after_publication=after_publication,
    )
    assert all(connection.closed for connection in connections)
    return result, active_capture


def _default_provider(
    chain: str, _settings: Settings, _deadline: float, _logger: Logger
) -> FixtureProvider:
    return FixtureProvider(chain)


def test_worker_reads_only_authorized_chains_and_runs_full_pipeline(harness: _Harness) -> None:
    db, _, connections = harness
    run = admit_run(db, ("victory", "osher-ad"))
    sources: list[FixtureProvider] = []

    def factory(
        chain: str, _settings: Settings, deadline: float, logger: Logger
    ) -> FixtureProvider:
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
    state = must(get_run_status(db, run.id))
    assert state.status == "SUCCEEDED" and state.github_run_id == "12345:1"
    assert db.execute(
        "SELECT chain_id,item_code,item_price,sample_count FROM public.products ORDER BY chain_id"
    ).fetchall() == [(chain, "007", "11.0000", 3) for chain in run.chains]
    assert db.execute("SELECT count(*) FROM public.chain_leases").fetchone() == (0,)
    assert "Private fixture product" not in str(capture.records)
    assert "synthetic-secret" not in str(capture.records)
    finished = next(record for record in capture.records if record["event"] == "run.finished")
    fields = dict_field(finished, "fields")
    assert fields["failed_chain_count"] == 0
    assert fields["failed_chains"] == []


def test_repeat_refresh_keeps_same_barcode_separate_by_market(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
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

    def refresh() -> list[TupleRow]:
        run = admit_run(db, settings.enabled_chains)
        code, _ = execute(harness, run.id, _default_provider, settings=settings)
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


def test_retag_resumes_after_refresh_and_audit_detects_wrong_country(harness: _Harness) -> None:
    from ingestor.embeddings.market import audit_countries, retag_country_page

    db, _, _ = harness

    def refresh(title: str) -> None:
        run = admit_run(db, ("victory",))
        provider = FixtureProvider("victory", title=title)

        def make_provider(
            _chain: str, _settings: Settings, _deadline: float, _logger: Logger
        ) -> FixtureProvider:
            return provider

        assert execute(harness, run.id, make_provider)[0] == 0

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


def test_worker_rejects_conflicting_market_without_replacing_catalog(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    assert execute(harness, run.id, _default_provider)[0] == 0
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
    code, _ = execute(harness, run.id, _default_provider, settings=load_settings({}))
    assert code == 1
    assert db.execute("SELECT * FROM public.products").fetchall() == previous


def test_cli_refresh_without_id_admits_and_publishes_using_worker_role(harness: _Harness) -> None:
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
            provider_factory=_default_provider,
            transport=Capture(),
        )
        == 0
    )
    assert db.execute("SELECT status FROM public.refresh_runs").fetchall() == [("SUCCEEDED",)]
    assert db.execute(
        "SELECT chain_id,item_price,sample_count FROM public.products"
    ).fetchall() == [("victory", "11.0000", 3)]
    assert all(connection.closed for connection in connections)


def test_cli_manual_conflict_preserves_existing_run_and_never_opens_provider(
    harness: _Harness,
) -> None:
    db, connect, _ = harness
    admit_run(db, ("victory",))

    def forbidden(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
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


def test_source_failure_does_not_prevent_other_chain_from_publishing(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory", "osher-ad"))

    def make_provider(
        chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        return FixtureProvider(chain, listing_error=chain == "osher-ad")

    code, capture = execute(harness, run.id, make_provider)
    state = must(get_run_status(db, run.id))
    assert code == 1 and state.status == "PARTIAL_FAILED"
    assert {chain.chain_id: chain.error_code for chain in state.chains} == {
        "osher-ad": "LISTING_FAILED",
        "victory": None,
    }
    assert db.execute("SELECT chain_id FROM public.products").fetchall() == [("victory",)]
    finished = next(record for record in capture.records if record["event"] == "run.finished")
    fields = dict_field(finished, "fields")
    assert fields["failed_chain_count"] == 1
    assert fields["failed_chains"] == [{"chain_id": "osher-ad", "error_code": "LISTING_FAILED"}]


def test_duplicate_delivery_does_not_construct_source_or_renewal_connection(
    harness: _Harness,
) -> None:
    db, _, connections = harness
    run = admit_run(db, ("victory",))
    assert execute(harness, run.id, _default_provider)[0] == 0
    before = len(connections)

    def forbidden(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        pytest.fail("duplicate delivery reached source")

    assert execute(harness, run.id, forbidden)[0] == 0
    assert len(connections) == before + 1


def test_cancellation_preserves_published_chain_and_aborts_remaining_work(
    harness: _Harness,
) -> None:
    db, _, _ = harness
    run = admit_run(db, ("osher-ad", "victory"))
    cancelled = Event()
    sources: list[FixtureProvider] = []

    def factory(
        chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        source = FixtureProvider(chain, action=cancelled.set if chain == "victory" else None)
        sources.append(source)
        return source

    code, capture = execute(harness, run.id, factory, cancelled=cancelled)
    assert code == 130 and must(get_run_status(db, run.id)).status == "PARTIAL_FAILED"
    assert db.execute("SELECT chain_id FROM public.products").fetchall() == [("osher-ad",)]
    assert all(source.closed for source in sources)
    assert len(sources[1].downloaded) == 1
    teardown = next(
        record for record in capture.records if record["event"] == "run.teardown_finished"
    )
    fields = dict_field(teardown, "fields")
    assert fields["failed_chain_count"] == 1
    assert fields["failed_chains"] == [{"chain_id": "victory", "error_code": "WORKER_ABORTED"}]


def test_heartbeat_database_failure_stops_before_publication(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    capture = Capture()
    source = FixtureProvider("victory", action=lambda: capture.heartbeat_failed.wait(4))

    def factory(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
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
    assert must(get_run_status(db, run.id)).status == "FAILED"
    assert "synthetic-private" not in str(capture.records)


def test_deadline_is_checked_after_inflight_source_returns(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))
    now = [0.0]

    def advance() -> None:
        now[0] = 2800.0

    source = FixtureProvider("victory", action=advance)

    def make_source(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        return source

    code, capture = execute(harness, run.id, make_source, clock=lambda: now[0])
    assert code == 1 and len(source.downloaded) == 1 and source.closed
    assert must(get_run_status(db, run.id)).status == "FAILED"
    assert "RUN_DEADLINE_EXCEEDED" in str(capture.records)


def test_cleanup_error_is_visible_and_does_not_discard_valid_catalog(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def make_source(
        chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        return FixtureProvider(chain, close_error=True)

    code, capture = execute(harness, run.id, make_source)
    assert code == 0 and must(get_run_status(db, run.id)).status == "SUCCEEDED"
    assert any(record["event"] == "provider.close_failed" for record in capture.records)
    assert "synthetic-private" not in str(capture.records)


def test_injected_cli_executes_authorized_run_without_loading_environment_files(
    harness: _Harness,
) -> None:
    db, connect, connections = harness
    run = admit_run(db, ("victory",))
    code = main(
        ["refresh", "--run-id", str(run.id)],
        env={
            "DATABASE_URL": "postgresql://unused:synthetic-secret@db.test/db",
            "GITHUB_RUN_ID": "12345",
        },
        provider_factory=_default_provider,
        connection_factory=connect,
        transport=Capture(),
    )
    assert code == 0 and must(get_run_status(db, run.id)).status == "SUCCEEDED"
    assert all(connection.closed for connection in connections)


def test_unavailable_authorized_chain_fails_before_source_construction(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def forbidden(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        pytest.fail("disabled chain reached source")

    code, _ = execute(
        harness, run.id, forbidden, settings=load_settings({"ENABLED_CHAINS": "osher-ad"})
    )
    assert code == 1 and must(get_run_status(db, run.id)).status == "FAILED"


def test_keyboard_interrupt_closes_source_and_finalizes_owned_run(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def interrupt() -> None:
        raise KeyboardInterrupt

    source = FixtureProvider("victory", action=interrupt)

    def make_source(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        return source

    code, _ = execute(harness, run.id, make_source)
    assert code == 130 and source.closed
    assert must(get_run_status(db, run.id)).status == "FAILED"


def test_publication_failure_aborts_run_but_preserves_previously_published_chain(
    harness: _Harness,
) -> None:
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
    code, capture = execute(harness, run.id, _default_provider)
    assert code == 1 and must(get_run_status(db, run.id)).status == "PARTIAL_FAILED"
    assert db.execute("SELECT chain_id FROM public.products").fetchall() == [("osher-ad",)]
    assert "private-write-error" not in str(capture.records)


def test_cli_handles_sigterm_cooperatively_and_restores_previous_handler(
    harness: _Harness,
) -> None:
    import signal

    db, connect, _ = harness
    run = admit_run(db, ("victory",))
    before = signal.getsignal(signal.SIGTERM)

    def terminate() -> None:
        handler = signal.getsignal(signal.SIGTERM)
        assert callable(handler)
        handler(signal.SIGTERM, None)

    def make_source(
        chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> FixtureProvider:
        return FixtureProvider(chain, action=terminate)

    code = main(
        ["refresh", "--run-id", str(run.id)],
        env={
            "DATABASE_URL": "postgresql://unused:synthetic-secret@db.test/db",
            "GITHUB_RUN_ID": "12345",
        },
        provider_factory=make_source,
        connection_factory=connect,
        transport=Capture(),
    )
    assert code == 130 and signal.getsignal(signal.SIGTERM) == before
    assert must(get_run_status(db, run.id)).status == "FAILED"


def test_default_cli_connection_factory_uses_database_url_for_real_worker(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ingestor import cli

    db, _, _ = harness
    run = admit_run(db, ("victory",))
    monkeypatch.setattr(cli, "PublishedProvider", _default_provider)
    url = f"postgresql://{db.info.user}@127.0.0.1:{db.info.port}/{db.info.dbname}"
    assert (
        main(
            ["refresh", "--run-id", str(run.id)],
            env={"DATABASE_URL": url, "GITHUB_RUN_ID": "12345"},
            transport=Capture(),
        )
        == 0
    )
    assert must(get_run_status(db, run.id)).status == "SUCCEEDED"


class EmbeddingServices:
    def __init__(self, db: psycopg.Connection, failure: str | None = None) -> None:
        self.db = db
        self.failure = failure
        self.batches: list[list[str]] = []
        self.models: list[str] = []
        self.rows: dict[int, dict[str, object]] = {}
        self.writes: list[int] = []
        self.before_write: Callable[[], None] | None = None

    def _handle_embed(self, body: dict[str, object]) -> httpx.Response:
        requests = [as_dict(item) for item in as_list(body["requests"])]
        passages: list[str] = []
        for item in requests:
            text = str_field(as_dict(as_list(dict_field(item, "content")["parts"])[0]), "text")
            if text.startswith(GEMINI_2_DOCUMENT_PREFIX):
                text = text.removeprefix(GEMINI_2_DOCUMENT_PREFIX)
            passages.append(text)
        self.batches.append(passages)
        self.models.append(str_field(requests[0], "model").removeprefix("models/"))
        if self.failure == "gemini":
            return httpx.Response(503)
        if self.failure == "input" and (len(requests) > 1 or "Invalid" in passages[0]):
            return httpx.Response(413)
        values = [1.0, *([0.0] * 767)]
        return httpx.Response(200, json={"embeddings": [{"values": values} for _ in passages]})

    def _handle_get(self, body: dict[str, object]) -> list[dict[str, object]]:
        assert body["consistencyLevel"] == "Strong"
        fields = [str(field) for field in as_list(body["outputFields"])]
        get_rows: list[dict[str, object]] = []
        for key_obj in as_list(body["id"]):
            assert type(key_obj) is int
            if key_obj in self.rows:
                get_rows.append({field: self.rows[key_obj].get(field) for field in fields})
        return get_rows

    def _handle_upsert(self, body: dict[str, object]) -> dict[str, object]:
        rows = [as_dict(entry) for entry in as_list(body["data"])]
        if self.before_write is not None:
            self.before_write()
        for row in rows:
            document = int_field(row, "primary_key")
            self.writes.append(document)
            if body.get("partialUpdate"):
                self.rows[document].update(row)
            else:
                self.rows[document] = row
        if self.failure == "zilliz":
            raise httpx.ReadTimeout("fixture: write committed before response")
        return {
            "upsertCount": len(rows),
            "upsertIds": [str(row["primary_key"]) for row in rows],
        }

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert self.db.info.transaction_status == psycopg.pq.TransactionStatus.IDLE
        assert self.db.execute("SELECT count(*) FROM public.chain_leases").fetchone() == (0,)
        body = json_dict(request.content.decode("utf-8"))
        path = request.url.path
        if path.endswith(":batchEmbedContents"):
            return self._handle_embed(body)
        data: object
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
                    {
                        "name": "vector",
                        "type": "FloatVector",
                        "params": [{"key": "dim", "value": "768"}],
                    },
                ],
                "indexes": [{"fieldName": "vector", "indexName": "vector"}],
            }
        elif path.endswith("/indexes/describe"):
            data = [
                {"fieldName": body["indexName"], "indexType": "AUTOINDEX", "metricType": "COSINE"}
            ]
        elif path.endswith("/entities/delete"):
            if self.failure == "delete":
                raise httpx.ReadTimeout("fixture: delete outcome unknown")
            raw_id = body["id"]
            assert isinstance(raw_id, (int, str))
            removed = self.rows.pop(int(raw_id), None)
            data = {"deleteCount": int(removed is not None)}
        elif path.endswith("/entities/get"):
            data = self._handle_get(body)
        elif path.endswith("/entities/query"):
            country = str_field(body, "filter").partition('"')[2].rstrip('"')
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
            data = self._handle_upsert(body)
        return httpx.Response(200, json={"code": 0, "data": data})

    def drain(self, *, limit: int = 16) -> DrainResult:
        with httpx.Client(transport=httpx.MockTransport(self)) as http:
            return drain(
                self.db,
                GeminiEmbedder(http, "stub", "https://gemini.test/v1beta"),
                ZillizVectorStore(http, "https://zilliz.test", "stub", "products"),
                batch_size=16,
                limit=limit,
            )

    def cleanup(self, document_id: int) -> bool:
        with httpx.Client(transport=httpx.MockTransport(self)) as http:
            store = ZillizVectorStore(http, "https://zilliz.test", "stub", "products")
            store.validate_schema()
            return worker.cleanup_retired_vector(self.db, store, document_id)


def test_filtered_backfill_only_sends_matching_names_and_resumes(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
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

    services = EmbeddingServices(db, "gemini")
    client = httpx.Client

    def fake_client(**_kwargs: object) -> httpx.Client:
        return client(transport=httpx.MockTransport(services))

    monkeypatch.setattr(filtered.httpx, "Client", fake_client)
    monkeypatch.setattr(filtered, "_PAGE_SIZE", 1)
    args = ["embeddings-backfill-by-name", "--name-terms", "סוכר, קמח, מים, סוכר"]
    database = {"DATABASE_URL": "postgresql://worker@db.test/catalog"}
    env = database | {
        "EMBEDDING_API_KEY": "stub",
        "EMBEDDING_BASE_URL": "https://gemini.test/v1beta",
        "ZILLIZ_URI": "https://zilliz.test",
        "ZILLIZ_TOKEN": "stub",
        "ZILLIZ_COLLECTION": "products",
    }
    capture = Capture()
    assert (
        main(args + ["--dry-run"], env=database, connection_factory=connect, transport=capture) == 0
    )
    last_fields = dict_field(capture.records[-1], "fields")
    assert last_fields["matched_count"] == 3
    assert last_fields["ready_count"] == 1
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
        assert len(as_list(row["vector"])) == 768
    assert db.execute(
        "SELECT item_code, status FROM public.product_embedding_revisions ORDER BY item_code"
    ).fetchall() == [("01", "ready"), ("02", "ready"), ("05", "ready"), ("06", "pending")]
    assert main(args, env=env, connection_factory=connect, transport=capture) == 0
    assert len(services.batches) == 3
    assert db.execute(
        "SELECT chain_id, item_code, complete FROM public.product_embedding_backfill"
    ).fetchone() == (None, None, False)


@pytest.mark.parametrize("failure", [None, "gemini", "zilliz"])
def test_embeddings_after_publication_and_resume_follow_same_document_ids(
    harness: _Harness, failure: str | None
) -> None:
    db, _, connections = harness
    services = EmbeddingServices(db, failure)
    run = admit_run(db, ("victory", "osher-ad"))
    results: list[DrainResult] = []

    def after_publication() -> int:
        assert all(connection.closed for connection in connections)
        results.append(services.drain())
        return 0

    code, _ = execute(
        harness,
        run.id,
        _default_provider,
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
        assert initial.stopped_for in {"GEMINI_UNAVAILABLE", "ZILLIZ_UNAVAILABLE"}
        if failure == "gemini":
            assert db.execute(
                "SELECT bool_and(next_attempt_at > now()) FROM public.product_embedding_revisions"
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
        assert len(as_list(row["vector"])) == 768
        if failure == "zilliz":
            assert services.writes.count(services.writes[0]) == 2
            assert {
                db_row[0]
                for db_row in db.execute(
                    "SELECT document_id FROM public.product_embedding_revisions "
                    "WHERE vector_write_unresolved"
                )
            } == set(services.writes)


def test_embedded_input_is_split_and_only_bad_passage_fails(harness: _Harness) -> None:
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"1": "Valid one", "2": "Invalid", "3": "Valid two"})
    services = EmbeddingServices(db, "input")
    result = services.drain()
    assert result.ready == 2 and result.failed == 1
    assert db.execute(
        "SELECT item_code FROM public.product_embedding_revisions WHERE status='failed'"
    ).fetchall() == [("2",)]


def test_claim_skip_locked_expiry_and_lease_token_fencing(harness: _Harness) -> None:
    db, connect, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"1": "First", "2": "Second"})
    with connect() as worker_conn:
        with db.transaction():
            first_id = must(
                db.execute(
                    "SELECT document_id FROM public.product_embedding_revisions "
                    "WHERE item_code='1' FOR UPDATE"
                ).fetchone()
            )[0]
            (second,) = claim_due(worker_conn, 2)
            assert second.document_id != first_id
        (expired,) = claim_due(db, 2, lease_seconds=0)
        (replacement,) = claim_due(worker_conn, 2)
        assert expired.document_id == replacement.document_id == first_id
        assert expired.token != replacement.token
        assert not finish_claim(db, expired, status="ready")
        assert not finish_claim(db, expired, status="pending", delay_seconds=5)
        assert finish_claim(worker_conn, replacement, status="ready")
        assert finish_claim(worker_conn, second, status="ready")


def test_late_upsert_cannot_replace_the_new_revision(harness: _Harness) -> None:
    db, connect, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"001": "Before"})
    retiring_id = must(
        db.execute("SELECT document_id FROM public.product_embedding_revisions").fetchone()
    )[0]
    assert type(retiring_id) is int
    services = EmbeddingServices(db)

    def replace_during_upsert() -> None:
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
    assert type(old[0]) is int and type(new[0]) is int
    assert old[0] != new[0] and {old[0], new[0]} == services.rows.keys()
    assert services.cleanup(old[0])
    assert set(services.rows) == {new[0]}


def test_retired_revision_with_a_timed_out_write_stays_queued_for_cleanup(
    harness: _Harness,
) -> None:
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


def test_cleanup_retries_after_a_timeout_and_after_confirmed_remote_deletion(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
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

    def interrupted(*_args: object) -> bool:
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


def test_restart_after_acknowledged_upsert_before_database_completion(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"001": "Before crash"})
    services = EmbeddingServices(db)

    def interrupted(*_args: object, **_kwargs: object) -> tuple[int, int]:
        raise RuntimeError("fixture: process stopped before the ready update")

    with monkeypatch.context() as patch:
        patch.setattr(worker, "finish_vector_writes", interrupted)
        with pytest.raises(RuntimeError, match="fixture: process stopped"):
            services.drain()
    assert len(services.rows) == 1
    assert services.drain().claimed == 0
    db.execute("UPDATE public.product_embedding_revisions SET lease_expires_at=now()")
    assert services.drain().ready == 1
    assert len(services.rows) == 1 and len(services.writes) == 2
    assert services.writes[0] == services.writes[1]


def test_failed_post_publication_callback_leaves_refresh_successful(harness: _Harness) -> None:
    db, _, _ = harness
    run = admit_run(db, ("victory",))

    def failed() -> int:
        raise RuntimeError("private remote details")

    code, capture = execute(
        harness,
        run.id,
        _default_provider,
        after_publication=failed,
    )
    assert code == 0
    assert must(get_run_status(db, run.id)).status == "SUCCEEDED"
    assert "embeddings.drain_failed" in str(capture.records)
    assert "private remote details" not in str(capture.records)


def test_backfill_waits_for_concurrent_publication_and_reads_the_new_catalog(
    harness: _Harness, monkeypatch: pytest.MonkeyPatch
) -> None:
    from concurrent.futures import ThreadPoolExecutor

    from ingestor.repository import embeddings, publication

    db, _, _ = harness
    initial = admit_run(db, ("victory",))
    code, _ = execute(harness, initial.id, _default_provider)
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

    def hold_publication(connection: psycopg.Connection, chain: str) -> None:
        lock(connection, chain)
        publication_locked.set()
        assert backfill_started.wait(4)

    def track_backfill(connection: psycopg.Connection, chain: str) -> None:
        if chain == "victory":
            backfill_started.set()
        lock(connection, chain)

    monkeypatch.setattr(publication, "lock_catalog", hold_publication)
    monkeypatch.setattr(embeddings, "lock_catalog", track_backfill)

    def do_backfill() -> BackfillPage:
        with psycopg.connect(db.info.dsn, autocommit=True) as connection:
            connection.execute("SET ROLE supermarket_ingestor")
            return embeddings.backfill_page(connection, 10)

    with ThreadPoolExecutor(max_workers=2) as threads:
        catalog = threads.submit(execute, harness, run.id, _default_provider)
        assert publication_locked.wait(4)
        backfill = threads.submit(do_backfill)
        assert backfill.result().registered == 0
        assert catalog.result()[0] == 0

    assert db.execute(
        "SELECT item_code,passage FROM public.product_embedding_revisions WHERE is_current"
    ).fetchall() == [("007", "Private fixture product\n60 ml")]


def test_mixed_queue_uses_enrolled_models_and_skips_corrupt_fingerprints(harness: _Harness) -> None:
    from ingestor.embeddings.text import CONTRACT

    db, _, _ = harness
    custom = replace(CONTRACT, model="custom-embed")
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


def test_backfill_dispatch_resumes_and_restarts_when_scope_or_contract_changes(
    harness: _Harness,
) -> None:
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

    def current() -> dict[str, int]:
        result: dict[str, int] = {}
        for row in db.execute(
            "SELECT item_code, document_id FROM public.product_embedding_revisions "
            "WHERE is_current ORDER BY item_code"
        ):
            item_code, doc_id = row
            assert isinstance(item_code, str) and type(doc_id) is int
            result[item_code] = doc_id
        return result

    def backfill(terms: str, revision: str = "2", *, pages: str = "1") -> int:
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
def test_lifecycle_runs_cleanup_retries_around_embedding(
    harness: _Harness, provider_pause: bool
) -> None:
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"01": "Old milk", "02": "Discontinued", "03": "Old bread"})
        retired: list[int] = []
        for row in db.execute(
            "SELECT document_id FROM public.product_embedding_revisions ORDER BY document_id"
        ):
            assert type(row[0]) is int
            retired.append(row[0])
        reconcile(db, "victory", {"01": "New milk", "02": None, "03": None})

    events: list[int | str] = []
    failures: dict[int, int] = dict(zip(retired, (1, 2, 3), strict=True))
    services = EmbeddingServices(db, "gemini" if provider_pause else None)

    def remote(request: httpx.Request) -> httpx.Response:
        if request.url.path.endswith("/entities/delete"):
            raw_id = json_dict(request.content.decode("utf-8"))["id"]
            assert isinstance(raw_id, (int, str))
            document = int(raw_id)
            events.append(document)
            if failures[document]:
                failures[document] -= 1
                return httpx.Response(503)
        elif request.url.path.endswith(":batchEmbedContents"):
            events.append("embed")
        return services(request)

    first, second, third = retired
    with httpx.Client(transport=httpx.MockTransport(remote)) as http:
        result = worker.run_embedding_cycle(
            db,
            GeminiEmbedder(http, "stub", "https://gemini.test/v1beta"),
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


def test_lifecycle_budget_exhaustion_keeps_retired_and_pending_work(harness: _Harness) -> None:
    db, _, _ = harness
    with db.transaction():
        reconcile(db, "victory", {"01": "Old milk"})
        reconcile(db, "victory", {"01": "New milk"})
    services = EmbeddingServices(db)
    with httpx.Client(transport=httpx.MockTransport(services)) as http:
        result = worker.run_embedding_cycle(
            db,
            GeminiEmbedder(http, "stub", "https://gemini.test/v1beta"),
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


def test_cycle_after_refresh_and_scoped_backfill_preserves_ready_mapping(
    harness: _Harness,
) -> None:
    from ingestor.embeddings.text import CONTRACT
    from ingestor.repository.embeddings import backfill_page

    db, _, _ = harness
    first = admit_run(db, ("victory",))
    assert execute(harness, first.id, _default_provider)[0] == 0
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
    assert execute(harness, second.id, _default_provider)[0] == 0

    custom = replace(CONTRACT, model="custom-embed", revision=2)
    assert backfill_page(db, 10, name_terms=("fixture",), contract=custom).registered == 1
    assert db.execute("SELECT document_id FROM public.ready_product_embeddings").fetchall() == []

    failed_once = False

    def remote(request: httpx.Request) -> httpx.Response:
        nonlocal failed_once
        if not failed_once and request.url.path.endswith("/entities/delete"):
            failed_once = True
            return httpx.Response(503)
        return services(request)

    with httpx.Client(transport=httpx.MockTransport(remote)) as http:
        result = worker.run_embedding_cycle(
            db,
            GeminiEmbedder(http, "stub", "https://gemini.test/v1beta"),
            ZillizVectorStore(http, "https://zilliz.test", "stub", "products"),
            batch_size=16,
            limit=None,
            time_budget=60,
        )

    assert result.before_embedding.deleted == 1
    assert result.drain.ready == 1 and result.cleanup_pending == 0
    (replacement,) = services.rows
    assert replacement not in old_ids
    assert len(as_list(services.rows[replacement]["vector"])) == 768
    assert services.models[-1] == custom.model
    assert db.execute(
        "SELECT item_code, document_id FROM public.ready_product_embeddings"
    ).fetchall() == [("007", replacement)]
