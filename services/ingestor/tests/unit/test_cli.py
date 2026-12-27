import json
import os
import subprocess
import sys
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from types import ModuleType, SimpleNamespace
from typing import Self
from uuid import UUID

import httpx
import psycopg
import pytest
from psycopg.abc import Params, Query
from psycopg.rows import TupleRow

from ingestor.cli import main
from ingestor.config import EmbeddingSettings, Settings
from ingestor.embeddings.client import GeminiEmbedder
from ingestor.embeddings.text import EmbeddingContract
from ingestor.embeddings.vector_store import ZillizVectorStore
from ingestor.logging.transports import ConsoleTransport
from ingestor.logging.types import Logger
from ingestor.repository.embeddings import BackfillPage
from tests.helpers import as_dict, as_list, dict_field, int_field, json_dict, str_field


class _StubCursor(psycopg.Cursor[TupleRow]):
    def __init__(self, rows: Sequence[TupleRow]) -> None:
        self._rows = list(rows)
        self._index = 0

    def fetchone(self) -> TupleRow | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[TupleRow]:
        return list(self._rows)

    def __iter__(self) -> Self:
        self._index = 0
        return self

    def __next__(self) -> TupleRow:
        if self._index >= len(self._rows):
            raise StopIteration
        row = self._rows[self._index]
        self._index += 1
        return row


class _StubConnection(psycopg.Connection):
    def __init__(self) -> None:
        pass

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def test_check_config_logs_safe_summary_and_flushes() -> None:
    import io

    stream = io.StringIO()
    code = main(["check-config"], env={}, transport=ConsoleTransport(stream))
    record = json_dict(stream.getvalue())
    assert code == 0
    assert record["event"] == "configuration.validated"
    assert dict_field(record, "fields")["chain_count"] == 9


def test_required_database_error_is_sanitized(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["check-config", "--require-database"], env={})
    record = json_dict(capsys.readouterr().err)
    assert code == 2
    assert record["event"] == "configuration.invalid"
    assert "DATABASE_URL" in str_field(record, "message")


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
def test_invalid_command_arguments_never_echo_values(
    args: Sequence[str], capsys: pytest.CaptureFixture[str]
) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(args, env={})
    assert exit_info.value.code == 2
    assert "secret-" not in capsys.readouterr().err


def test_refresh_requires_execution_context_before_connection(
    capsys: pytest.CaptureFixture[str],
) -> None:
    code = main(
        ["refresh", "--run-id", "31318188-526e-4cad-aad2-c914228910fd"],
        env={"DATABASE_URL": "postgresql://worker:synthetic-secret@db.test/catalog"},
    )
    record = json_dict(capsys.readouterr().err)
    assert code == 2
    assert record["event"] == "configuration.invalid"
    assert dict_field(record, "fields")["entry_point"] == "refresh"
    assert "synthetic-secret" not in json.dumps(record)


def test_probe_rejects_disabled_chain(capsys: pytest.CaptureFixture[str]) -> None:
    code = main(["probe", "--chains", "carrefour"], env={"ENABLED_CHAINS": "shufersal"})
    assert code == 2
    assert json_dict(capsys.readouterr().err)["event"] == "configuration.invalid"


def test_help_subprocess_needs_no_database_configuration() -> None:
    env = {key: value for key, value in os.environ.items() if key != "DATABASE_URL"}
    env["PYTHONDONTWRITEBYTECODE"] = "1"
    result = subprocess.run(
        [sys.executable, "-m", "ingestor.cli", "--help"],
        capture_output=True,
        text=True,
        env=env,
        timeout=10,
        check=False,
    )
    assert result.returncode == 0
    assert "check-config" in result.stdout
    assert result.stderr == ""


def test_probe_dispatches_validated_bounds_without_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ingestor.providers import trial

    calls: list[tuple[Sequence[str], int]] = []

    def probe(
        chains: Sequence[str], _settings: Settings, _logger: Logger, *, max_branches: int
    ) -> int:
        calls.append((chains, max_branches))
        return 1

    monkeypatch.setattr(trial, "run_probe", probe)
    assert main(["probe", "--chains", "rami-levy", "--max-branches", "1"], env={}) == 1
    assert calls == [(("rami-levy",), 1)]


def test_scheduled_dispatches_with_execution_context_and_shared_factories(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ingestor import cli

    calls: list[str] = []

    def scheduled(*, execution_id: str, **_kwargs: object) -> int:
        calls.append(execution_id)
        return 1

    monkeypatch.setattr(cli, "run_scheduled", scheduled)
    assert (
        main(
            ["scheduled"],
            env={
                "DATABASE_URL": "postgresql://worker:synthetic-secret@db.test/db",
                "GITHUB_RUN_ID": "12345",
            },
            connection_factory=_StubConnection,
        )
        == 1
    )
    assert calls == ["12345:1"]


def test_embeddings_drain_dispatches_with_bootstrapped_configuration(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ingestor import cli

    calls: list[tuple[object, Mapping[str, str], int, int | None, float]] = []

    def drain(
        connect: object,
        env: Mapping[str, str],
        batch_size: int,
        _logger: Logger,
        *,
        limit: int | None,
        time_budget: float,
    ) -> int:
        calls.append((connect, env, batch_size, limit, time_budget))
        return 1

    monkeypatch.setattr(cli, "run_embedding_drain", drain)
    env = {"DATABASE_URL": "postgresql://user@db.test/test", "EMBEDDING_BATCH_SIZE": "8"}
    assert (
        cli.main(["embeddings-drain", "--limit", "12"], env=env, connection_factory=_StubConnection)
        == 1
    )
    assert len(calls) == 1
    assert calls[0][1:] == (env, 8, 12, 60)
    assert (
        cli.main(
            ["embeddings-drain", "--all-due", "--time-budget-seconds", "10200"],
            env=env,
            connection_factory=_StubConnection,
        )
        == 1
    )
    assert calls[-1][1:] == (env, 8, None, 10200)


def test_after_refresh_drain_is_opt_in(monkeypatch: pytest.MonkeyPatch) -> None:
    from ingestor import cli

    callbacks: list[object] = []

    def manual(_run_id: UUID | None, **options: object) -> int:
        callbacks.append(options.get("after_publication"))
        return 0

    monkeypatch.setattr(cli, "run_manual", manual)
    env = {"DATABASE_URL": "postgresql://user@db.test/test", "GITHUB_RUN_ID": "1234"}
    assert cli.main(["refresh"], env=env, connection_factory=_StubConnection) == 0
    assert (
        cli.main(
            ["refresh"],
            env=env | {"EMBEDDING_DRAIN_AFTER_REFRESH": "1"},
            connection_factory=_StubConnection,
        )
        == 0
    )
    assert callbacks[0] is None
    assert callable(callbacks[1])


def test_backfill_dispatches_without_remote_credentials(monkeypatch: pytest.MonkeyPatch) -> None:
    from ingestor import cli

    calls: list[tuple[int | None, int, bool, tuple[str, ...]]] = []

    def backfill(
        _connect: object,
        _logger: Logger,
        *,
        pages: int | None,
        page_size: int,
        restart: bool,
        embedding: EmbeddingSettings,
    ) -> int:
        calls.append((pages, page_size, restart, embedding.name_terms))
        return 0

    monkeypatch.setattr(cli, "run_embedding_backfill", backfill)
    assert (
        cli.main(
            ["embeddings-backfill", "--pages", "2", "--page-size", "10", "--restart"],
            env={"DATABASE_URL": "postgresql://user@db.test/test"},
            connection_factory=_StubConnection,
        )
        == 0
    )
    assert calls == [(2, 10, True, ())]


def test_backfill_defaults_to_four_pages_and_all_maps_to_unbounded(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ingestor import cli

    calls: list[tuple[int | None, int, bool]] = []

    def backfill(
        _connect: object,
        _logger: Logger,
        *,
        pages: int | None,
        page_size: int,
        restart: bool,
        embedding: EmbeddingSettings,
    ) -> int:
        _ = embedding
        calls.append((pages, page_size, restart))
        return 0

    monkeypatch.setattr(cli, "run_embedding_backfill", backfill)
    env = {"DATABASE_URL": "postgresql://user@db.test/test"}
    assert cli.main(["embeddings-backfill"], env=env, connection_factory=_StubConnection) == 0
    assert (
        cli.main(
            ["embeddings-backfill", "--all", "--page-size", "10", "--restart"],
            env=env,
            connection_factory=_StubConnection,
        )
        == 0
    )
    assert calls == [(4, 250, False), (None, 10, True)]


def test_backfill_all_and_pages_are_mutually_exclusive(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exit_info:
        main(["embeddings-backfill", "--all", "--pages", "2"], env={})
    assert exit_info.value.code == 2
    assert "2" not in capsys.readouterr().err


class _CursorConnection(_StubConnection):
    def __init__(self, saved_cursor: tuple[str, str] = ("victory", "001")) -> None:
        self._saved_cursor = saved_cursor

    def execute(
        self,
        query: Query,
        params: Params | None = None,
        *,
        prepare: bool | None = None,
        binary: bool = False,
    ) -> psycopg.Cursor[TupleRow]:
        _ = params, prepare, binary
        assert isinstance(query, str) and "product_embedding_backfill" in query
        return _StubCursor([self._saved_cursor])


def _run_unbounded_backfill(
    monkeypatch: pytest.MonkeyPatch,
    page_factory: Callable[[psycopg.Connection], BackfillPage],
    *,
    restart: bool = False,
) -> tuple[int, list[tuple[int, bool, tuple[str, ...], EmbeddingContract]]]:
    import io

    from ingestor.config import load_embedding_settings
    from ingestor.embeddings import backfill
    from ingestor.logging import create_logger

    calls: list[tuple[int, bool, tuple[str, ...], EmbeddingContract]] = []

    def page(
        connection: psycopg.Connection,
        page_size: int,
        *,
        restart: bool,
        name_terms: tuple[str, ...],
        contract: EmbeddingContract,
    ) -> BackfillPage:
        calls.append((page_size, restart, name_terms, contract))
        if len(calls) > 3:
            raise RuntimeError("cursor loop did not terminate")
        return page_factory(connection)

    def counts(_connection: psycopg.Connection) -> dict[str, int]:
        return {"pending": 0, "ready": 0, "failed": 0, "superseded": 0}

    monkeypatch.setattr(backfill, "backfill_page", page)
    monkeypatch.setattr(backfill, "queue_counts", counts)
    code = backfill.run_embedding_backfill(
        _CursorConnection,
        create_logger(transport=ConsoleTransport(io.StringIO())),
        pages=None,
        page_size=1,
        restart=restart,
        embedding=load_embedding_settings({}),
    )
    return code, calls


def test_backfill_all_stops_when_saved_cursor_does_not_advance(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    code, calls = _run_unbounded_backfill(monkeypatch, lambda _connection: BackfillPage(1, 1, 1))
    assert code == 0
    assert len(calls) == 1


def test_backfill_all_stops_on_zero_row_page(monkeypatch: pytest.MonkeyPatch) -> None:
    code, calls = _run_unbounded_backfill(
        monkeypatch, lambda _connection: BackfillPage(0, 0, 0, complete=False)
    )
    assert code == 0
    assert len(calls) == 1


def test_backfill_all_stops_when_repository_reports_complete(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    code, calls = _run_unbounded_backfill(
        monkeypatch, lambda _connection: BackfillPage(complete=True)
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
    def __init__(self) -> None:
        self.rows: dict[int, dict[str, object]] = {}
        self.upserts: list[list[dict[str, object]]] = []
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        body = json_dict((request.content or b"{}").decode("utf-8"))
        path = request.url.path
        data: object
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
            rows = [as_dict(entry) for entry in as_list(body["data"])]
            self.upserts.append(rows)
            for row in rows:
                if "vector" in row:
                    assert len(as_list(row["vector"])) == _AUXILIARY_DIMENSIONS
                primary_key = int_field(row, "primary_key")
                existing = self.rows.setdefault(primary_key, {"primary_key": primary_key})
                existing.update(row)
            data = {
                "upsertCount": len(rows),
                "upsertIds": [str(row["primary_key"]) for row in rows],
            }
        elif path.endswith("/entities/get"):
            fields = [str(f) for f in as_list(body["outputFields"])]
            get_rows: list[dict[str, object]] = []
            for doc_obj in as_list(body["id"]):
                assert isinstance(doc_obj, int)
                if (row := self.rows.get(doc_obj)) is not None:
                    get_rows.append({field: row[field] for field in fields if field in row})
            data = get_rows
        elif path.endswith("/entities/query"):
            raw_expr = body.get("filter", "")
            assert isinstance(raw_expr, str)
            if not raw_expr:
                count = len(self.rows)
            else:
                prefix = 'country_code == "'
                assert raw_expr.startswith(prefix) and raw_expr.endswith('"')
                country = raw_expr[len(prefix) : -1]
                count = sum(row.get("country_code") == country for row in self.rows.values())
            data = [{"count(*)": count}]
        else:
            raise AssertionError(f"Unexpected Zilliz path: {path}")
        return httpx.Response(200, json={"code": 0, "data": data})


class _GeminiServer:
    def __init__(self) -> None:
        self.requests: list[httpx.Request] = []

    def __call__(self, request: httpx.Request) -> httpx.Response:
        self.requests.append(request)
        body = json_dict(request.content.decode("utf-8"))
        embeddings: list[dict[str, list[float]]] = []
        for entry in as_list(body["requests"]):
            item = as_dict(entry)
            dimensions = int_field(item, "outputDimensionality")
            embeddings.append({"values": [1.0] + [0.0] * (dimensions - 1)})
        return httpx.Response(200, json={"embeddings": embeddings})


class _CaptureLogger:
    def __init__(self) -> None:
        self.records: list[tuple[str, dict[str, object]]] = []

    def child(self, **_context: object) -> Self:
        return self

    def debug(self, event: str, _message: str, **fields: object) -> None:
        self.records.append((event, fields))

    def info(self, event: str, _message: str, **fields: object) -> None:
        self.records.append((event, fields))

    def warn(self, event: str, _message: str, **fields: object) -> None:
        self.records.append((event, fields))

    def error(self, event: str, _message: str, **fields: object) -> None:
        self.records.append((event, fields))

    def fatal(self, event: str, _message: str, **fields: object) -> None:
        self.records.append((event, fields))

    def flush(self, _timeout: float = 1.0) -> None:
        pass


def _install_http(
    monkeypatch: pytest.MonkeyPatch,
    module: ModuleType,
    handler: Callable[[httpx.Request], httpx.Response],
) -> None:
    real_client = httpx.Client

    def factory(
        *,
        timeout: httpx.Timeout | float | None = None,
        trust_env: bool = True,
    ) -> httpx.Client:
        _ = trust_env
        if timeout is None:
            return real_client(transport=httpx.MockTransport(handler))
        return real_client(timeout=timeout, transport=httpx.MockTransport(handler))

    monkeypatch.setattr(module, "httpx", SimpleNamespace(Client=factory, Timeout=httpx.Timeout))


def _service_handler(
    zilliz: _ZillizServer, gemini: _GeminiServer
) -> Callable[[httpx.Request], httpx.Response]:
    def handle(request: httpx.Request) -> httpx.Response:
        if request.url.host == "zilliz.test":
            return zilliz(request)
        if request.url.host == "gemini.test":
            return gemini(request)
        raise AssertionError(f"Unexpected host: {request.url}")

    return handle


def _record(logger: _CaptureLogger, event: str) -> dict[str, object]:
    return next(fields for name, fields in logger.records if name == event)


def test_filtered_backfill_uses_gemini_settings_and_configured_dimensions(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ingestor.config import load_embedding_settings
    from ingestor.embeddings import filtered

    zilliz = _ZillizServer()
    gemini = _GeminiServer()
    _install_http(monkeypatch, filtered, _service_handler(zilliz, gemini))

    class Connection(_StubConnection):
        def execute(
            self,
            query: Query,
            params: Params | None = None,
            *,
            prepare: bool | None = None,
            binary: bool = False,
        ) -> psycopg.Cursor[TupleRow]:
            _ = params, prepare, binary
            assert isinstance(query, str) and "public.chains" in query
            return _StubCursor([("victory",)])

    pages: list[tuple[str | None, tuple[int, ...]]] = [("first", (101,)), (None, ())]
    page_iter = iter(pages)

    def fake_enroll(*_args: object, **_kwargs: object) -> tuple[str | None, tuple[int, ...]]:
        return next(page_iter)

    monkeypatch.setattr(filtered, "enroll_matching_page", fake_enroll)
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

    def fake_counts(*_args: object) -> dict[str, int]:
        return next(counts)

    monkeypatch.setattr(filtered, "matching_queue_counts", fake_counts)
    embedded_widths: list[int] = []
    contract = load_embedding_settings(_AUXILIARY_ENV).contract

    def drain(
        _connection: psycopg.Connection,
        embedder: GeminiEmbedder,
        store: ZillizVectorStore,
        **_kwargs: object,
    ) -> SimpleNamespace:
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
    assert len(as_list(zilliz.rows[101]["vector"])) == 1536
    request = gemini.requests[0]
    assert request.url == (
        "https://gemini.test/v1beta/models/gemini-embedding-2:batchEmbedContents"
    )
    assert request.headers["x-goog-api-key"] == "gemini-test-key"
    req_body = json_dict(request.content.decode("utf-8"))
    assert as_dict(as_list(req_body["requests"])[0])["outputDimensionality"] == 1536
    assert zilliz.requests[0].headers["Authorization"] == "Bearer zilliz-test-token"


def test_pilot_uses_gemini_settings_and_counts_one_float32_vector(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ingestor.config import load_embedding_settings
    from ingestor.embeddings import pilot

    zilliz = _ZillizServer()
    gemini = _GeminiServer()
    _install_http(monkeypatch, pilot, _service_handler(zilliz, gemini))
    logger = _CaptureLogger()

    def make_logger(**_kwargs: object) -> _CaptureLogger:
        return logger

    monkeypatch.setattr(pilot, "create_logger", make_logger)
    monkeypatch.setattr(pilot, "load_environment", lambda: dict(_AUXILIARY_ENV))

    class Connection(_StubConnection):
        def execute(
            self,
            query: Query,
            params: Params | None = None,
            *,
            prepare: bool | None = None,
            binary: bool = False,
        ) -> psycopg.Cursor[TupleRow]:
            _ = params, prepare, binary
            assert isinstance(query, str)
            if "public.ready_product_embeddings" in query:
                return _StubCursor([(101,), (102,)])
            assert "NOT is_current" in query
            return _StubCursor([(0,)])

    def make_factory(*_args: object, **_kwargs: object) -> type[Connection]:
        return Connection

    def fake_enroll(_connection: psycopg.Connection) -> tuple[tuple[int, int], tuple[int, int]]:
        return ((101, 102), (101, 102))

    monkeypatch.setattr(pilot, "make_connection_factory", make_factory)
    monkeypatch.setattr(pilot, "enroll_pilot", fake_enroll)
    ticks = iter([10.0, 12.0])
    monkeypatch.setattr(pilot, "monotonic", lambda: next(ticks))

    contract = load_embedding_settings(_AUXILIARY_ENV).contract

    def drain(
        _connection: psycopg.Connection,
        embedder: GeminiEmbedder,
        store: ZillizVectorStore,
        **_kwargs: object,
    ) -> SimpleNamespace:
        store.validate_schema()
        (vector,) = embedder.embed_batch(["duplicate"], contract)
        store.upsert_batch([(doc_id, "IL", vector.values) for doc_id in (101, 102)])
        return SimpleNamespace(retry=0, failed=0, stopped_for=None)

    monkeypatch.setattr(pilot, "drain", drain)
    assert pilot.main() == 0
    assert [len(as_list(row["vector"])) for row in zilliz.rows.values()] == [1536, 1536]
    finished = _record(logger, "embeddings.pilot_drain_finished")
    assert finished["vector_bytes"] == 4 * 1536 * 2
    verified = _record(logger, "embeddings.pilot_verified")
    assert verified["duplicate_pair_verified"] is True
    request = gemini.requests[0]
    assert request.url.host == "gemini.test"
    assert request.headers["x-goog-api-key"] == "gemini-test-key"
    req_body = json_dict(request.content.decode("utf-8"))
    assert as_dict(as_list(req_body["requests"])[0])["outputDimensionality"] == 1536


def test_country_retag_and_audit_preserve_single_configured_width_vector(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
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

    class Connection(_StubConnection):
        def execute(
            self,
            query: Query,
            params: Params | None = None,
            *,
            prepare: bool | None = None,
            binary: bool = False,
        ) -> psycopg.Cursor[TupleRow]:
            _ = query, params, prepare, binary
            raise AssertionError("Country pagination must use mocked repository reads")

    @contextmanager
    def lock(_connection: psycopg.Connection, document_id: int) -> Generator[bool]:
        assert document_id == 7
        yield True

    confirmed: list[int] = []

    def fake_page(
        _connection: psycopg.Connection, after: int, _limit: int
    ) -> tuple[tuple[int, str], ...]:
        return () if after >= 7 else ((7, "IL"),)

    def fake_ready_country(*_args: object) -> str:
        return "IL"

    def fake_begin(*_args: object) -> bool:
        return False

    def fake_confirm(_connection: psycopg.Connection, document_id: int) -> None:
        confirmed.append(document_id)

    def fake_counts(_connection: psycopg.Connection) -> dict[str, dict[str, int]]:
        return {"IL": {"ready_count": 1, "invalid_product_count": 0}}

    monkeypatch.setattr(market, "ready_country_page", fake_page)
    monkeypatch.setattr(market, "lock_vector_document", lock)
    monkeypatch.setattr(market, "ready_country", fake_ready_country)
    monkeypatch.setattr(market, "begin_ready_vector_write", fake_begin)
    monkeypatch.setattr(market, "confirm_vector_write", fake_confirm)
    monkeypatch.setattr(market, "country_catalog_counts", fake_counts)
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
def test_auxiliary_embedding_modules_have_no_dual_vector_or_legacy_calls(module_name: str) -> None:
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
