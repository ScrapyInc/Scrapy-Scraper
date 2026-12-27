from collections.abc import Sequence
from types import SimpleNamespace
from typing import Self
from uuid import UUID, uuid4

import psycopg
import pytest

from ingestor.config import load_settings
from ingestor.logging import create_logger
from ingestor.runs import manual
from ingestor.runs.admission import AdmissionError


class _StubConnection(psycopg.Connection):
    def __init__(self) -> None:
        pass

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None


def test_manual_admits_all_enabled_chains_then_uses_regular_worker(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_id = uuid4()
    connection = _StubConnection()
    settings = load_settings({})
    calls: list[str] = []

    def admit(actual: object, chains: Sequence[str]) -> SimpleNamespace:
        assert actual is connection and chains == settings.enabled_chains
        calls.append("admit")
        return SimpleNamespace(id=run_id)

    def worker(actual: UUID, **_kwargs: object) -> int:
        assert actual == run_id
        calls.append("worker")
        return 0

    def available(_conn: object, chains: Sequence[str], **_kw: object) -> Sequence[str]:
        return chains

    monkeypatch.setattr(manual, "available_refresh_chains", available)
    monkeypatch.setattr(manual, "admit_run", admit)
    monkeypatch.setattr(manual, "run_worker", worker)
    assert (
        manual.run_manual(
            settings=settings,
            logger=create_logger(),
            connection_factory=lambda: connection,
        )
        == 0
    )
    assert calls == ["admit", "worker"]


def test_existing_api_run_does_not_create_another_admission(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_id = uuid4()

    def worker(actual: UUID, **_kwargs: object) -> int:
        return 0 if actual == run_id else 1

    monkeypatch.setattr(manual, "run_worker", worker)
    assert manual.run_manual(run_id, logger=create_logger()) == 0


def test_admission_conflict_does_not_start_worker(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    def conflict(*_args: object) -> object:
        raise AdmissionError("CHAIN_BUSY")

    def available(_conn: object, chains: Sequence[str], **_kw: object) -> Sequence[str]:
        return chains

    monkeypatch.setattr(manual, "available_refresh_chains", available)
    monkeypatch.setattr(manual, "admit_run", conflict)
    assert (
        manual.run_manual(
            settings=load_settings({}),
            logger=create_logger(),
            connection_factory=_StubConnection,
        )
        == 1
    )
    assert "CHAIN_BUSY" in capsys.readouterr().err
