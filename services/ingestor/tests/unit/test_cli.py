import json
import os
import subprocess
import sys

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
