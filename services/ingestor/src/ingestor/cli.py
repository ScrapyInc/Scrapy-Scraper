"""CLI composition root. Collection is enabled only after its implementation gates."""

import argparse
import re
import signal
from collections.abc import Iterator, Mapping, Sequence
from contextlib import contextmanager
from threading import Event, current_thread, main_thread
from uuid import UUID

from .chains import CHAINS
from .config import ConfigurationError, load_settings, parse_embedding_name_terms
from .embeddings.backfill import run_embedding_backfill
from .environment import EnvironmentFileError, load_environment
from .logging import create_logger
from .logging.types import Transport
from .providers.published import PublishedProvider
from .repository.connection import DatabaseConnectionError, make_connection_factory
from .runs.manual import run_manual
from .runs.schedule import run_scheduled
from .runs.worker import ConnectionFactory, ProviderFactory

_COUNTRY_COMMANDS = ("embeddings-retag-country", "embeddings-audit-country")
_EMBEDDING_COMMANDS = (
    "embeddings-drain",
    "embeddings-backfill",
    "embeddings-backfill-by-name",
    *_COUNTRY_COMMANDS,
)
# Parsing must not import the embedding HTTP stack before a command needs it.
DEFAULT_DRAIN_LIMIT = 128
DEFAULT_DRAIN_SECONDS = 60
MAX_DRAIN_SECONDS = 10_200


@contextmanager
def _cancel_on_sigterm() -> Iterator[Event]:
    cancelled = Event()
    previous = None
    if current_thread() is main_thread():
        previous = signal.signal(signal.SIGTERM, lambda *_: cancelled.set())
    try:
        yield cancelled
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)


def run_embedding_drain(*args, **kwargs):
    from .embeddings.worker import run_embedding_drain as command

    if "cancelled" in kwargs:
        return command(*args, **kwargs)
    with _cancel_on_sigterm() as cancelled:
        return command(*args, **kwargs, cancelled=cancelled.is_set)


def run_filtered_backfill(*args, **kwargs):
    from .embeddings.filtered import run_filtered_backfill as command

    return command(*args, **kwargs)


def run_country_operation(*args, **kwargs):
    from .embeddings.market import run_country_operation as command

    return command(*args, **kwargs)


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> None:
        # argparse's generated errors can echo arbitrary credential-bearing input.
        super().error("Invalid command arguments; use --help")


def _branches(value: str) -> int:
    try:
        count = int(value)
        if not 1 <= count <= 3:
            raise ValueError
        return count
    except ValueError:
        raise argparse.ArgumentTypeError("Branch count must be 1..3") from None


def _embedding_limit(value: str) -> int:
    try:
        limit = int(value)
        if not 1 <= limit <= 1000:
            raise ValueError
        return limit
    except ValueError:
        raise argparse.ArgumentTypeError("Embedding count must be 1..1000") from None


def _document_cursor(value: str) -> int:
    if re.fullmatch(r"[0-9]{1,16}", value) and int(value) <= 2**53 - 1:
        return int(value)
    raise argparse.ArgumentTypeError("Invalid document cursor")


def _drain_seconds(value: str) -> int:
    try:
        seconds = int(value)
        if 1 <= seconds <= MAX_DRAIN_SECONDS:
            return seconds
    except ValueError:
        pass
    raise argparse.ArgumentTypeError(f"Budget must be 1..{MAX_DRAIN_SECONDS} seconds")


def _chains(value: str) -> tuple[str, ...]:
    ids = tuple(part.strip() for part in value.split(","))
    known = {chain.id for chain in CHAINS}
    if len(set(ids)) != len(ids) or any(chain not in known for chain in ids):
        raise argparse.ArgumentTypeError("Unknown or duplicate chain ID")
    return ids


def _name_terms(value: str) -> tuple[str, ...]:
    try:
        return parse_embedding_name_terms(value)
    except ValueError as error:
        raise argparse.ArgumentTypeError(str(error)) from None


def _parser() -> argparse.ArgumentParser:
    parser = _Parser(prog="ingestor")
    commands = parser.add_subparsers(dest="command", required=True)
    check = commands.add_parser(
        "check-config", help="Validate process settings without connections"
    )
    check.add_argument("--require-database", action="store_true")
    refresh = commands.add_parser("refresh", help="Admit and execute a full manual refresh")
    refresh.add_argument("--run-id", type=UUID, help="Optional existing API-admitted run")
    scheduled = commands.add_parser("scheduled", help="Claim and execute the Israel daily refresh")
    scheduled.add_argument("--timezone", choices=["Asia/Jerusalem"], default="Asia/Jerusalem")
    probe = commands.add_parser("probe", help="Run a bounded provider feasibility probe")
    probe.add_argument("--chains", type=_chains)
    probe.add_argument("--max-branches", type=_branches, default=1)
    pilot = commands.add_parser(
        "pilot", help="Validate production collection without database writes"
    )
    pilot.add_argument("--chains", type=_chains)
    embeddings = commands.add_parser(
        "embeddings-drain", help="Clean retired vectors and embed due products with Gemini"
    )
    drain_limit = embeddings.add_mutually_exclusive_group()
    drain_limit.add_argument("--limit", type=_embedding_limit, default=DEFAULT_DRAIN_LIMIT)
    drain_limit.add_argument(
        "--all-due", action="store_true", help="Drain until idle or time is up"
    )
    embeddings.add_argument(
        "--time-budget-seconds", type=_drain_seconds, default=DEFAULT_DRAIN_SECONDS
    )
    backfill = commands.add_parser("embeddings-backfill", help="Queue pages of existing products")
    backfill.add_argument("--page-size", type=_embedding_limit, default=250)
    backfill_pages = backfill.add_mutually_exclusive_group()
    backfill_pages.add_argument("--pages", type=_embedding_limit, default=4)
    backfill_pages.add_argument(
        "--all",
        action="store_true",
        help="Continue until the catalog cursor is complete",
    )
    backfill.add_argument("--restart", action="store_true", help="Begin a new pass from the start")
    filtered = commands.add_parser(
        "embeddings-backfill-by-name", help="Enroll and embed products matching name tokens"
    )
    filtered.add_argument(
        "--name-terms", required=True, type=_name_terms, help="Comma-separated whole name tokens"
    )
    filtered.add_argument("--dry-run", action="store_true", help="Count matches without writing")
    retag = commands.add_parser(
        "embeddings-retag-country", help="Resume in-place country tagging for ready vectors"
    )
    retag.add_argument("--after", type=_document_cursor, default=0)
    retag.add_argument("--page-size", type=_embedding_limit, default=100)
    retag.add_argument("--pages", type=_embedding_limit, default=1)
    audit = commands.add_parser(
        "embeddings-audit-country", help="Compare current SQL and Zilliz country membership"
    )
    audit.add_argument("--page-size", type=_embedding_limit, default=250)
    return parser


def main(
    argv: Sequence[str] | None = None,
    *,
    env: Mapping[str, str] | None = None,
    transport: Transport | None = None,
    provider_factory: ProviderFactory | None = None,
    connection_factory: ConnectionFactory | None = None,
) -> int:
    args = _parser().parse_args(argv)
    try:
        process = load_environment(env)
        settings = load_settings(
            process,
            require_database=args.command in ("refresh", "scheduled", *_EMBEDDING_COMMANDS)
            or getattr(args, "require_database", False),
        )
        chains = getattr(args, "chains", None) or settings.enabled_chains
        if any(chain not in settings.enabled_chains for chain in chains):
            raise ConfigurationError("Requested chains must be enabled in ENABLED_CHAINS")
    except (ConfigurationError, EnvironmentFileError) as error:
        logger = create_logger(transport=transport)
        try:
            logger.error("configuration.invalid", str(error))
            return 2
        finally:
            logger.flush()
    logger = create_logger(
        level=settings.log_level,
        environment=settings.log_env,
        version=settings.app_version,
        transport=transport,
    ).child(
        entry_point=args.command,
        **({"run_id": str(args.run_id)} if args.command == "refresh" and args.run_id else {}),
    )
    try:
        if args.command == "check-config":
            logger.info(
                "configuration.validated", "Process configuration is valid", chain_count=len(chains)
            )
            return 0
        if args.command == "probe":
            from .providers.trial import run_probe

            return run_probe(chains, settings, logger, max_branches=args.max_branches)
        if args.command == "pilot":
            from .pilot import run_pilot

            return run_pilot(chains, settings, logger, provider_factory or PublishedProvider)
        if args.command in _EMBEDDING_COMMANDS:
            try:
                connect = connection_factory or make_connection_factory(
                    settings.database_url or "", env=process
                )
            except DatabaseConnectionError as error:
                logger.error(
                    "configuration.invalid",
                    "Database connection configuration is invalid",
                    error_code=str(error),
                )
                return 2
            if args.command in _COUNTRY_COMMANDS:
                return run_country_operation(
                    connect,
                    process,
                    logger,
                    audit=args.command == "embeddings-audit-country",
                    page_size=args.page_size,
                    pages=getattr(args, "pages", 1),
                    after=getattr(args, "after", 0),
                )
            if args.command == "embeddings-backfill":
                return run_embedding_backfill(
                    connect,
                    logger,
                    pages=None if args.all else args.pages,
                    page_size=args.page_size,
                    restart=args.restart,
                    embedding=settings.embedding,
                )
            if args.command == "embeddings-backfill-by-name":
                return run_filtered_backfill(
                    connect,
                    process,
                    settings.embedding_batch_size,
                    logger,
                    name_terms=args.name_terms,
                    dry_run=args.dry_run,
                    contract=settings.embedding.contract,
                )
            return run_embedding_drain(
                connect,
                process,
                settings.embedding_batch_size,
                logger,
                limit=None if args.all_due else args.limit,
                time_budget=args.time_budget_seconds,
            )
        if args.command in ("refresh", "scheduled"):
            execution_id = process.get("GITHUB_RUN_ID", "")
            attempt = process.get("GITHUB_RUN_ATTEMPT", "1")
            if not re.fullmatch(r"[0-9]{1,30}", execution_id) or not re.fullmatch(
                r"[0-9]{1,10}", attempt
            ):
                logger.error("configuration.invalid", "GitHub execution correlation is required")
                return 2
            try:
                connect = (
                    connection_factory
                    if connection_factory is not None
                    else make_connection_factory(settings.database_url or "", env=process)
                )
            except DatabaseConnectionError as error:
                logger.error(
                    "configuration.invalid",
                    "Database connection configuration is invalid",
                    error_code=str(error),
                )
                return 2
            with _cancel_on_sigterm() as cancelled:
                parameters = dict(
                    execution_id=f"{execution_id}:{attempt}",
                    settings=settings,
                    connection_factory=connect,
                    provider_factory=PublishedProvider
                    if provider_factory is None
                    else provider_factory,
                    logger=logger,
                    cancelled=cancelled,
                )
                if process.get("EMBEDDING_DRAIN_AFTER_REFRESH") == "1":
                    parameters["after_publication"] = lambda: run_embedding_drain(
                        connect,
                        process,
                        settings.embedding_batch_size,
                        logger,
                        cancelled=cancelled.is_set,
                    )
                return (
                    run_manual(args.run_id, **parameters)
                    if args.command == "refresh"
                    else run_scheduled(**parameters)
                )
        logger.error(
            "command.unavailable",
            "Collection command is not enabled yet",
            error_code="UNSUPPORTED_COMMAND",
        )
        return 3
    finally:
        logger.flush()


if __name__ == "__main__":
    raise SystemExit(main())
