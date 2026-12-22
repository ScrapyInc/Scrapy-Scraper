import json
import os
import subprocess
import sys
from contextlib import contextmanager
from types import SimpleNamespace

import httpx
import pytest

from ingestor.cli import main
from ingestor.logging.transports import ConsoleTransport


def test_check_config_logs_safe_summary_and_flushes():
    import io

    stream = io.StringIO()
    code = main(["check-config"], env={}, transport=ConsoleTransport(stream))
    record = json.loads(stream.getvalue())
    assert code == 0
    assert record["event"] == "configuration.validated"
    assert record["fields"]["chain_count"] == 9


def test_required_database_error_is_sanitized(capsys):
    code = main(["check-config", "--require-database"], env={})
    record = json.loads(capsys.readouterr().err)
    assert code == 2
    assert record["event"] == "configuration.invalid"
    assert "DATABASE_URL" in record["message"]


@pytest.mark.parametrize(
    "args",
    [
        ["refresh", "--run-id", "secret-invalid-uuid"],
        ["scheduled", "--timezone", "secret-invalid-zone"],
        ["probe", "--chains", "secret-unknown-chain"],
        ["probe", "--max-branches", "0"],
        ["probe", "--max-branches", "4"],
        ["embeddings-backfill-by-name", "--name-terms", "secret-two words"],
        ["embeddings-backfill-by-name", "--name-terms", ","],
        ["embeddings-backfill-by-name", "--dry-run"],
    ],
)
def test_invalid_command_arguments_never_echo_values(args, capsys):
    with pytest.raises(SystemExit) as exit_info:
        main(args, env={})
    assert exit_info.value.code == 2
    assert "secret-" not in capsys.readouterr().err


def test_refresh_requires_execution_context_before_connection(capsys):
    code = main(
        ["refresh", "--run-id", "31318188-526e-4cad-aad2-c914228910fd"],
        env={"DATABASE_URL": "postgresql://worker:synthetic-secret@db.test/catalog"},
    )
    record = json.loads(capsys.readouterr().err)
    assert code == 2
    assert record["event"] == "configuration.invalid"
    assert record["fields"]["entry_point"] == "refresh"
    assert "synthetic-secret" not in json.dumps(record)


def test_probe_rejects_disabled_chain(capsys):
    code = main(["probe", "--chains", "carrefour"], env={"ENABLED_CHAINS": "shufersal"})
    assert code == 2
    assert json.loads(capsys.readouterr().err)["event"] == "configuration.invalid"


def test_help_subprocess_needs_no_database_configuration():
    env = {key: value for key, value in os.environ.items() if key != "DATABASE_URL"}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    result = subprocess.run(
        [sys.executable, "-m", "ingestor.cli", "--help"],
        capture_output=True,
        text=True,
        env=env,
        timeout=10,
    )
    assert result.returncode == 0
    assert "check-config" in result.stdout
    assert result.stderr == ""


def test_probe_dispatches_validated_bounds_without_database(monkeypatch):
    from ingestor.providers import trial

    calls = []

    def probe(chains, settings, logger, *, max_branches):
        calls.append((chains, max_branches))
        return 1

    monkeypatch.setattr(trial, "run_probe", probe)
    assert main(["probe", "--chains", "rami-levy", "--max-branches", "1"], env={}) == 1
    assert calls == [(("rami-levy",), 1)]


def test_scheduled_dispatches_with_execution_context_and_shared_factories(monkeypatch):
    from ingestor import cli

    calls = []

    def scheduled(**kwargs):
        calls.append(kwargs["execution_id"])
        return 1

    monkeypatch.setattr(cli, "run_scheduled", scheduled)
    assert (
        main(
            ["scheduled"],
            env={
                "DATABASE_URL": "postgresql://worker:synthetic-secret@db.test/db",
                "GITHUB_RUN_ID": "12345",
            },
            connection_factory=lambda: None,
        )
        == 1
    )
    assert calls == ["12345:1"]


def test_embeddings_drain_dispatches_with_bootstrapped_configuration(monkeypatch):
    from ingestor import cli

    calls = []

    def drain(connect, env, batch_size, logger, *, limit, time_budget):
        calls.append((connect, env, batch_size, limit, time_budget))
        return 1

    monkeypatch.setattr(cli, "run_embedding_drain", drain)
    env = {"DATABASE_URL": "postgresql://user@db.test/test", "EMBEDDING_BATCH_SIZE": "8"}
    assert (
        cli.main(["embeddings-drain", "--limit", "12"], env=env, connection_factory=object()) == 1
    )
    assert len(calls) == 1
    assert calls[0][1:] == (env, 8, 12, 60)
    assert (
        cli.main(
            ["embeddings-drain", "--all-due", "--time-budget-seconds", "10200"],
            env=env,
            connection_factory=object(),
        )
        == 1
    )
    assert calls[-1][1:] == (env, 8, None, 10200)


def test_after_refresh_drain_is_opt_in(monkeypatch):
    from ingestor import cli

    callbacks = []

    def manual(run_id, **options):
        callbacks.append(options.get("after_publication"))
        return 0

    monkeypatch.setattr(cli, "run_manual", manual)
    env = {"DATABASE_URL": "postgresql://user@db.test/test", "GITHUB_RUN_ID": "1234"}
    assert cli.main(["refresh"], env=env, connection_factory=object()) == 0
    assert (
        cli.main(
            ["refresh"],
            env=env | {"EMBEDDING_DRAIN_AFTER_REFRESH": "1"},
            connection_factory=object(),
        )
        == 0
    )
    assert callbacks[0] is None
    assert callable(callbacks[1])


def test_backfill_dispatches_without_remote_credentials(monkeypatch):
    from ingestor import cli

    calls = []

    def backfill(connect, logger, *, pages, page_size, restart, embedding):
        calls.append((pages, page_size, restart, embedding.name_terms))
        return 0

    monkeypatch.setattr(cli, "run_embedding_backfill", backfill)
    assert (
        cli.main(
            ["embeddings-backfill", "--pages", "2", "--page-size", "10", "--restart"],
            env={"DATABASE_URL": "postgresql://user@db.test/test"},
            connection_factory=object(),
        )
        == 0
    )
    assert calls == [(2, 10, True, ())]


def test_backfill_defaults_to_four_pages_and_all_maps_to_unbounded(monkeypatch):
    from ingestor import cli

    calls = []

    def backfill(connect, logger, *, pages, page_size, restart, embedding):
        calls.append((pages, page_size, restart))
        return 0

    monkeypatch.setattr(cli, "run_embedding_backfill", backfill)
    env = {"DATABASE_URL": "postgresql://user@db.test/test"}
    assert cli.main(["embeddings-backfill"], env=env, connection_factory=object()) == 0
    assert (
        cli.main(
            ["embeddings-backfill", "--all", "--page-size", "10", "--restart"],
            env=env,
            connection_factory=object(),
        )
        == 0
    )
    assert calls == [(4, 250, False), (None, 10, True)]


def test_backfill_all_and_pages_are_mutually_exclusive(capsys):
    with pytest.raises(SystemExit) as exit_info:
        main(["embeddings-backfill", "--all", "--pages", "2"], env={})
    assert exit_info.value.code == 2
    assert "2" not in capsys.readouterr().err


class _CursorConnection:
    def __init__(self, cursor=("victory", "001")):
        self.cursor = cursor

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def execute(self, query, params=None):
        assert "product_embedding_backfill" in query
        return self

    def fetchone(self):
        return self.cursor


def _run_unbounded_backfill(monkeypatch, page_factory, *, restart=False):
    import io

    from ingestor.config import load_embedding_settings
    from ingestor.embeddings import backfill
    from ingestor.logging import create_logger

    calls = []

    def page(connection, page_size, *, restart, name_terms, contract):
        calls.append((page_size, restart, name_terms, contract))
        if len(calls) > 3:
            raise RuntimeError("cursor loop did not terminate")
        return page_factory(connection)

    monkeypatch.setattr(backfill, "backfill_page", page)
    monkeypatch.setattr(
        backfill,
        "queue_counts",
        lambda connection: {"pending": 0, "ready": 0, "failed": 0, "superseded": 0},
    )
    code = backfill.run_embedding_backfill(
        _CursorConnection,
        create_logger(transport=ConsoleTransport(io.StringIO())),
        pages=None,
        page_size=1,
        restart=restart,
        embedding=load_embedding_settings({}),
    )
    return code, calls


def test_backfill_all_stops_when_saved_cursor_does_not_advance(monkeypatch):
    from ingestor.repository.embeddings import BackfillPage

    code, calls = _run_unbounded_backfill(monkeypatch, lambda connection: BackfillPage(1, 1, 1))
    assert code == 0
    assert len(calls) == 1


def test_backfill_all_stops_on_zero_row_page(monkeypatch):
    from ingestor.repository.embeddings import BackfillPage

    code, calls = _run_unbounded_backfill(
        monkeypatch, lambda connection: BackfillPage(0, 0, 0, complete=False)
    )
    assert code == 0
    assert len(calls) == 1


def test_backfill_all_stops_when_repository_reports_complete(monkeypatch):
    from ingestor.repository.embeddings import BackfillPage

    code, calls = _run_unbounded_backfill(
        monkeypatch, lambda connection: BackfillPage(complete=True)
    )
    assert code == 0
    assert len(calls) == 1


_AUXILIARY_DIMENSIONS = 1536
_AUXILIARY_ENV = {
    "DATABASE_URL": "postgresql://worker@db.test/catalog",
    "EMBEDDING_API_KEY": "gemini-test-key",
    "EMBEDDING_BASE_URL": "https://gemini.test/v1beta",
    "EMBEDDING_DIMENSIONS": str(_AUXILIARY_DIMENSIONS),
    "ZILLIZ_URI": "https://zilliz.test",
    "ZILLIZ_TOKEN": "zilliz-test-token",
    "ZILLIZ_COLLECTION": "products",
}


class _ZillizServer:
    def __init__(self):
        self.rows = {}
        self.upserts = []
        self.requests = []

    def __call__(self, request):
        self.requests.append(request)
        body = json.loads(request.content or b"{}")
        path = request.url.path
        if path.endswith("/collections/describe"):
            data = {
                "autoId": False,
                "fields": [
                    {
                        "name": "primary_key",
                        "type": "Int64",
                        "primaryKey": True,
                        "autoId": False,
                    },
                    {
                        "name": "country_code",
                        "type": "VarChar",
                        "params": {"max_length": 2},
                    },
                    {
                        "name": "vector",
                        "type": "FloatVector",
                        "params": [{"key": "dim", "value": str(_AUXILIARY_DIMENSIONS)}],
                    },
                ],
                "indexes": [{"fieldName": "vector", "indexName": "vector_idx"}],
            }
        elif path.endswith("/indexes/describe"):
            data = [
                {
                    "fieldName": "vector",
                    "indexType": "AUTOINDEX",
                    "metricType": "COSINE",
                }
            ]
        elif path.endswith("/entities/upsert"):
            rows = body["data"]
            self.upserts.append(rows)
            for row in rows:
                if "vector" in row:
                    assert len(row["vector"]) == _AUXILIARY_DIMENSIONS
                primary_key = row["primary_key"]
                existing = self.rows.setdefault(primary_key, {"primary_key": primary_key})
                existing.update(row)
            data = {
                "upsertCount": len(rows),
                "upsertIds": [str(row["primary_key"]) for row in rows],
            }
        elif path.endswith("/entities/get"):
            fields = body["outputFields"]
            data = [
                {field: row[field] for field in fields if field in row}
                for document_id in body["id"]
                if (row := self.rows.get(document_id)) is not None
            ]
        elif path.endswith("/entities/query"):
            expression = body.get("filter", "")
            if not expression:
                count = len(self.rows)
            else:
                prefix = 'country_code == "'
                assert expression.startswith(prefix) and expression.endswith('"')
                country = expression[len(prefix) : -1]
                count = sum(row.get("country_code") == country for row in self.rows.values())
            data = [{"count(*)": count}]
        else:
            raise AssertionError(f"Unexpected Zilliz path: {path}")
        return httpx.Response(200, json={"code": 0, "data": data})


class _GeminiServer:
    def __init__(self):
        self.requests = []

    def __call__(self, request):
        self.requests.append(request)
        body = json.loads(request.content)
        embeddings = []
        for item in body["requests"]:
            dimensions = item["outputDimensionality"]
            embeddings.append({"values": [1.0] + [0.0] * (dimensions - 1)})
        return httpx.Response(200, json={"embeddings": embeddings})


class _CaptureLogger:
    def __init__(self):
        self.records = []

    def info(self, event, message, **fields):
        self.records.append((event, fields))

    def warn(self, event, message, **fields):
        self.records.append((event, fields))

    def error(self, event, message, **fields):
        self.records.append((event, fields))

    def flush(self):
        pass


def _install_http(monkeypatch, module, handler):
    real_client = httpx.Client

    def factory(*args, **kwargs):
        kwargs.pop("trust_env", None)
        kwargs["transport"] = httpx.MockTransport(handler)
        return real_client(*args, **kwargs)

    monkeypatch.setattr(module, "httpx", SimpleNamespace(Client=factory, Timeout=httpx.Timeout))


def _service_handler(zilliz, gemini):
    def handle(request):
        if request.url.host == "zilliz.test":
            return zilliz(request)
        if request.url.host == "gemini.test":
            return gemini(request)
        raise AssertionError(f"Unexpected host: {request.url}")

    return handle


def _record(logger, event):
    return next(fields for name, fields in logger.records if name == event)


def test_filtered_backfill_uses_gemini_settings_and_configured_dimensions(monkeypatch):
    from ingestor.config import load_embedding_settings
    from ingestor.embeddings import filtered

    zilliz = _ZillizServer()
    gemini = _GeminiServer()
    _install_http(monkeypatch, filtered, _service_handler(zilliz, gemini))

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, query, params=None):
            assert "public.chains" in query
            return SimpleNamespace(fetchall=lambda: [("victory",)])

    pages = iter([("first", (101,)), (None, ())])
    monkeypatch.setattr(filtered, "enroll_matching_page", lambda *args, **kwargs: next(pages))
    counts = iter(
        [
            {
                "matched_count": 1,
                "ready_count": 0,
                "pending_count": 1,
                "failed_count": 0,
                "unenrolled_count": 0,
            },
            {
                "matched_count": 1,
                "ready_count": 1,
                "pending_count": 0,
                "failed_count": 0,
                "unenrolled_count": 0,
            },
        ]
    )
    monkeypatch.setattr(filtered, "matching_queue_counts", lambda *args: next(counts))
    embedded_widths = []

    def drain(connection, embedder, store, **kwargs):
        store.validate_schema()
        (vector,) = embedder.embed_batch(["passage"], contract)
        embedded_widths.append(len(vector.values))
        store.upsert_batch([(101, "IL", vector.values)])
        return SimpleNamespace(
            ready=1,
            failed=0,
            contract_mismatches=0,
            retry=0,
            stale=0,
            stopped_for=None,
            remote_http_status=None,
            remote_transport_error=None,
        )

    monkeypatch.setattr(filtered, "drain", drain)
    contract = load_embedding_settings(_AUXILIARY_ENV).contract
    logger = _CaptureLogger()
    code = filtered.run_filtered_backfill(
        Connection,
        _AUXILIARY_ENV,
        8,
        logger,
        name_terms=("sugar",),
        dry_run=False,
        contract=contract,
    )
    assert code == 0, logger.records
    assert embedded_widths == [1536]
    assert len(zilliz.rows[101]["vector"]) == 1536
    request = gemini.requests[0]
    assert request.url == (
        "https://gemini.test/v1beta/models/gemini-embedding-2:batchEmbedContents"
    )
    assert request.headers["x-goog-api-key"] == "gemini-test-key"
    assert json.loads(request.content)["requests"][0]["outputDimensionality"] == 1536
    assert zilliz.requests[0].headers["Authorization"] == "Bearer zilliz-test-token"


def test_pilot_uses_gemini_settings_and_counts_one_float32_vector(monkeypatch):
    from ingestor.config import load_embedding_settings
    from ingestor.embeddings import pilot

    zilliz = _ZillizServer()
    gemini = _GeminiServer()
    _install_http(monkeypatch, pilot, _service_handler(zilliz, gemini))
    logger = _CaptureLogger()
    monkeypatch.setattr(pilot, "create_logger", lambda **_: logger)
    monkeypatch.setattr(pilot, "load_environment", lambda: dict(_AUXILIARY_ENV))

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, query, params=None):
            if "public.ready_product_embeddings" in query:
                return [(101,), (102,)]
            assert "NOT is_current" in query
            return SimpleNamespace(fetchone=lambda: (0,))

    monkeypatch.setattr(pilot, "make_connection_factory", lambda *args, **kwargs: Connection)
    monkeypatch.setattr(pilot, "enroll_pilot", lambda connection: ((101, 102), (101, 102)))
    ticks = iter([10.0, 12.0])
    monkeypatch.setattr(pilot, "monotonic", lambda: next(ticks))

    contract = load_embedding_settings(_AUXILIARY_ENV).contract

    def drain(connection, embedder, store, **kwargs):
        store.validate_schema()
        (vector,) = embedder.embed_batch(["duplicate"], contract)
        store.upsert_batch([(doc_id, "IL", vector.values) for doc_id in (101, 102)])
        return SimpleNamespace(retry=0, failed=0, stopped_for=None)

    monkeypatch.setattr(pilot, "drain", drain)
    assert pilot.main() == 0
    assert [len(row["vector"]) for row in zilliz.rows.values()] == [1536, 1536]
    finished = _record(logger, "embeddings.pilot_drain_finished")
    assert finished["vector_bytes"] == 4 * 1536 * 2
    verified = _record(logger, "embeddings.pilot_verified")
    assert verified["duplicate_pair_verified"] is True
    request = gemini.requests[0]
    assert request.url.host == "gemini.test"
    assert request.headers["x-goog-api-key"] == "gemini-test-key"
    assert json.loads(request.content)["requests"][0]["outputDimensionality"] == 1536


def test_country_retag_and_audit_preserve_single_configured_width_vector(monkeypatch):
    from ingestor.embeddings import market

    zilliz = _ZillizServer()
    gemini = _GeminiServer()
    _install_http(monkeypatch, market, _service_handler(zilliz, gemini))
    vector = [0.0] * _AUXILIARY_DIMENSIONS
    vector[0] = 1.0
    zilliz.rows[7] = {
        "primary_key": 7,
        "country_code": "ES",
        "vector": list(vector),
    }
    logger = _CaptureLogger()

    class Connection:
        def __enter__(self):
            return self

        def __exit__(self, *exc):
            return False

        def execute(self, *args, **kwargs):
            raise AssertionError("Country pagination must use mocked repository reads")

    @contextmanager
    def lock(connection, document_id):
        assert document_id == 7
        yield True

    confirmed = []
    monkeypatch.setattr(
        market,
        "ready_country_page",
        lambda connection, after, limit: () if after >= 7 else ((7, "IL"),),
    )
    monkeypatch.setattr(market, "lock_vector_document", lock)
    monkeypatch.setattr(market, "ready_country", lambda *args: "IL")
    monkeypatch.setattr(market, "begin_ready_vector_write", lambda *args: False)
    monkeypatch.setattr(market, "confirm_vector_write", lambda *args: confirmed.append(args[1]))
    monkeypatch.setattr(
        market,
        "country_catalog_counts",
        lambda connection: {"IL": {"ready_count": 1, "invalid_product_count": 0}},
    )
    env = {name: value for name, value in _AUXILIARY_ENV.items() if name.startswith("ZILLIZ_")}
    env["EMBEDDING_DIMENSIONS"] = str(_AUXILIARY_DIMENSIONS)
    assert market.run_country_operation(Connection, env, logger, audit=False, page_size=2) == 0
    assert confirmed == [7]
    assert zilliz.rows[7]["country_code"] == "IL"
    assert zilliz.rows[7]["vector"] == vector
    assert zilliz.upserts[-1] == [{"primary_key": 7, "country_code": "IL"}]
    retag = _record(logger, "embeddings.country_retag_page")
    assert retag["updated_count"] == 1

    assert market.run_country_operation(Connection, env, logger, audit=True, page_size=2) == 0
    assert _record(logger, "embeddings.country_audit")["ready"] is True


@pytest.mark.parametrize("module_name", ["filtered", "pilot", "market"])
def test_auxiliary_embedding_modules_have_no_dual_vector_or_legacy_calls(module_name):
    import inspect

    from ingestor.embeddings import filtered, market, pilot

    module = {"filtered": filtered, "pilot": pilot, "market": market}[module_name]
    source = inspect.getsource(module)
    for legacy in (
        "NvidiaEmbedder",
        "nvidia_api_key",
        "short_dimensions",
        "vector2048",
        "vector768",
        "both_vectors",
    ):
        assert legacy not in source
    assert "dimensions=" in source
