from collections.abc import Mapping
from dataclasses import replace
from threading import Event
from uuid import uuid4

import psycopg
import pytest

from ingestor.cli import main
from ingestor.config import Settings, load_settings
from ingestor.logging import create_logger
from ingestor.logging.types import Logger
from ingestor.providers.types import Provider
from ingestor.runs.worker import run_worker


def forbidden_connection() -> psycopg.Connection:
    pytest.fail("operation occurred before worker preflight completed")


def forbidden_provider(
    _chain: str, _settings: Settings, _deadline: float, _logger: Logger
) -> Provider:
    pytest.fail("operation occurred before worker preflight completed")


@pytest.mark.parametrize(
    ("run_timeout_minutes", "run_lease_seconds", "heartbeat_seconds"),
    [
        (46, 300, 30),
        (45, 301, 30),
        (45, 300, 300),
        (45, 300, 0),
    ],
)
def test_invalid_worker_timing_does_not_claim_or_open_connections(
    run_timeout_minutes: int, run_lease_seconds: int, heartbeat_seconds: int
) -> None:
    assert (
        run_worker(
            uuid4(),
            execution_id="12345:1",
            settings=replace(
                load_settings({}),
                run_timeout_minutes=run_timeout_minutes,
                run_lease_seconds=run_lease_seconds,
                heartbeat_seconds=heartbeat_seconds,
            ),
            connection_factory=forbidden_connection,
            provider_factory=forbidden_provider,
            logger=create_logger(),
        )
        == 2
    )


def test_cancellation_before_claim_leaves_run_and_connections_untouched() -> None:
    cancelled = Event()
    cancelled.set()
    assert (
        run_worker(
            uuid4(),
            execution_id="12345:1",
            settings=load_settings({}),
            connection_factory=forbidden_connection,
            provider_factory=forbidden_provider,
            logger=create_logger(),
            cancelled=cancelled,
        )
        == 130
    )


@pytest.mark.parametrize(
    "github",
    [
        {},
        {"GITHUB_RUN_ID": "synthetic-secret"},
        {"GITHUB_RUN_ID": "12345", "GITHUB_RUN_ATTEMPT": "bad-secret"},
    ],
)
def test_injected_cli_requires_safe_execution_correlation_before_connection(
    github: Mapping[str, str], capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        main(
            ["refresh", "--run-id", str(uuid4())],
            env={"DATABASE_URL": "postgresql://worker:synthetic-secret@db.test/db", **github},
            connection_factory=forbidden_connection,
            provider_factory=forbidden_provider,
        )
        == 2
    )
    assert "secret" not in capsys.readouterr().err


def test_provider_injection_cannot_bypass_required_execution_context() -> None:
    assert (
        main(
            ["refresh", "--run-id", str(uuid4())],
            env={"DATABASE_URL": "postgresql://worker:synthetic-secret@db.test/db"},
            provider_factory=forbidden_provider,
        )
        == 2
    )


@pytest.mark.parametrize("bad_run", [True, False])
def test_invalid_worker_identity_is_rejected_before_binding_input_to_logs(
    bad_run: bool, capsys: pytest.CaptureFixture[str]
) -> None:
    assert (
        run_worker(
            "synthetic-secret" if bad_run else uuid4(),
            execution_id="12345:1" if bad_run else "synthetic-secret",
            settings=load_settings({}),
            connection_factory=forbidden_connection,
            provider_factory=forbidden_provider,
            logger=create_logger(),
        )
        == 2
    )
    assert "synthetic-secret" not in capsys.readouterr().err
