import io
from collections.abc import Callable, Iterator
from types import SimpleNamespace

import psycopg
import pytest

from ingestor import pilot
from ingestor.cli import main
from ingestor.config import Settings, load_settings
from ingestor.logging import create_logger
from ingestor.logging.transports import ConsoleTransport
from ingestor.logging.types import Logger
from ingestor.providers.stream import SourceError
from ingestor.providers.types import Branch, PublishedFile


class _StubProvider:
    source_chain_id = "stub"

    def __init__(self, on_close: Callable[[], None]) -> None:
        self._on_close = on_close

    def list_branches(self) -> tuple[Branch, ...]:
        return ()

    def iter_files(self) -> Iterator[PublishedFile]:
        return iter(())

    def download(self, file: PublishedFile) -> bytes:
        _ = file
        return b""

    def close(self) -> None:
        self._on_close()


def test_pilot_cli_uses_production_collection_closes_provider_and_never_opens_database(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    closed: list[bool] = []
    provider = _StubProvider(lambda: closed.append(True))
    calls: list[tuple[object, str]] = []

    def collect(
        source: object,
        *,
        chain_id: str,
        settings: Settings,
        logger: Logger,
        check: Callable[[], None],
    ) -> SimpleNamespace:
        _ = settings, logger
        calls.append((source, chain_id))
        check()
        return SimpleNamespace(
            aggregation=SimpleNamespace(can_publish=True, products=("private product",)),
            successful_branches=(1, 2, 3),
            attempted_branches=(1, 2, 3),
        )

    monkeypatch.setattr(pilot, "collect_chain", collect)
    stream = io.StringIO()

    def forbidden() -> psycopg.Connection:
        raise AssertionError("Database access forbidden")

    def provider_factory(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> _StubProvider:
        return provider

    assert (
        main(
            ["pilot", "--chains", "rami-levy"],
            env={},
            transport=ConsoleTransport(stream),
            provider_factory=provider_factory,
            connection_factory=forbidden,
        )
        == 0
    )
    assert calls == [(provider, "rami-levy")] and closed == [True]
    assert '"product_count": 1' in stream.getvalue()
    assert "private product" not in stream.getvalue()


def test_source_failure_continues_to_other_chains_and_cleans_up(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    visited: list[str] = []
    closed: list[str] = []

    def factory(
        chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> _StubProvider:
        visited.append(chain)
        return _StubProvider(lambda: closed.append(chain))

    def fail(*_args: object, **_kwargs: object) -> object:
        raise SourceError("HTTP_403")

    monkeypatch.setattr(pilot, "collect_chain", fail)
    assert (
        pilot.run_pilot(("rami-levy", "victory"), load_settings({}), create_logger(), factory) == 1
    )
    assert visited == closed == ["rami-levy", "victory"]


def test_expired_deadline_stops_before_provider_io() -> None:
    ticks = iter([0.0, 2701.0, 2701.0, 2701.0, 2701.0])

    def forbidden(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> _StubProvider:
        raise AssertionError("Provider must not be opened")

    assert (
        pilot.run_pilot(
            ("rami-levy",), load_settings({}), create_logger(), forbidden, clock=lambda: next(ticks)
        )
        == 1
    )


def test_deferred_chain_rejected_before_provider_io() -> None:
    def forbidden(
        _chain: str, _settings: Settings, _deadline: float, _logger: Logger
    ) -> _StubProvider:
        raise AssertionError("Provider must not be opened")

    assert pilot.run_pilot(("carrefour",), load_settings({}), create_logger(), forbidden) == 2
