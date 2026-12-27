import argparse
import re
import signal
from collections.abc import Callable, Generator, Mapping, Sequence
from contextlib import contextmanager
from threading import Event, current_thread, main_thread
from types import FrameType
from typing import NoReturn, TypeGuard
from uuid import UUID

from .chains import CHAINS
from .config import ConfigurationError, Settings, load_settings, parse_embedding_name_terms
from .embeddings.backfill import run_embedding_backfill
from .embeddings.text import CONTRACT, EmbeddingContract
from .environment import EnvironmentFileError, load_environment
from .logging import create_logger
from .logging.types import Logger, Transport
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
DEFAULT_DRAIN_LIMIT = 128
DEFAULT_DRAIN_SECONDS = 60
MAX_DRAIN_SECONDS = 10_200


@contextmanager
def _cancel_on_sigterm() -> Generator[Event]:
    cancelled = Event()
    previous = None
    if current_thread() is main_thread():

        def _handle_sigterm(_signum: int, _frame: FrameType | None) -> None:
            cancelled.set()

        previous = signal.signal(signal.SIGTERM, _handle_sigterm)
    try:
        yield cancelled
    finally:
        if previous is not None:
            signal.signal(signal.SIGTERM, previous)


def run_embedding_drain(
    connect: ConnectionFactory,
    env: Mapping[str, str],
    batch_size: int,
    logger: Logger,
    *,
    limit: int | None = DEFAULT_DRAIN_LIMIT,
    time_budget: float = DEFAULT_DRAIN_SECONDS,
    cancelled: Callable[[], bool] | None = None,
) -> int:
    from .embeddings.worker import run_embedding_drain as command

    if cancelled is not None:
        return command(
            connect,
            env,
            batch_size,
            logger,
            limit=limit,
            time_budget=time_budget,
            cancelled=cancelled,
        )
    with _cancel_on_sigterm() as stop_event:
        return command(
            connect,
            env,
            batch_size,
            logger,
            limit=limit,
            time_budget=time_budget,
            cancelled=stop_event.is_set,
        )


def run_filtered_backfill(
    connect: ConnectionFactory,
    env: Mapping[str, str],
    batch_size: int,
    logger: Logger,
    *,
    name_terms: Sequence[str],
    dry_run: bool,
    contract: EmbeddingContract = CONTRACT,
) -> int:
    from .embeddings.filtered import run_filtered_backfill as command

    return command(
        connect,
        env,
        batch_size,
        logger,
        name_terms=name_terms,
        dry_run=dry_run,
        contract=contract,
    )


def run_country_operation(
    connect: ConnectionFactory,
    env: Mapping[str, str],
    logger: Logger,
    *,
    audit: bool,
    page_size: int,
    pages: int = 1,
    after: int = 0,
) -> int:
    from .embeddings.market import run_country_operation as command

    return command(
        connect,
        env,
        logger,
        audit=audit,
        page_size=page_size,
        pages=pages,
        after=after,
    )


class _Parser(argparse.ArgumentParser):
    def error(self, message: str) -> NoReturn:
        super().error("Invalid command arguments; use --help")


def _branches(value: str) -> int:
    try:
        count = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Branch count must be 1..3") from None
    if not 1 <= count <= 3:
        raise argparse.ArgumentTypeError("Branch count must be 1..3")
    return count


def _embedding_limit(value: str) -> int:
    try:
        limit = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError("Embedding count must be 1..1000") from None
    if not 1 <= limit <= 1000:
        raise argparse.ArgumentTypeError("Embedding count must be 1..1000")
    return limit


def _document_cursor(value: str) -> int:
    if re.fullmatch(r"[0-9]{1,16}", value) and int(value) <= 2**53 - 1:
        return int(value)
    raise argparse.ArgumentTypeError("Invalid document cursor")


def _drain_seconds(value: str) -> int:
    try:
        seconds = int(value)
    except ValueError:
        raise argparse.ArgumentTypeError(f"Budget must be 1..{MAX_DRAIN_SECONDS} seconds") from None
    if not 1 <= seconds <= MAX_DRAIN_SECONDS:
        raise argparse.ArgumentTypeError(f"Budget must be 1..{MAX_DRAIN_SECONDS} seconds")
    return seconds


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


def _arg_str(args: argparse.Namespace, name: str) -> str:
    value: object = getattr(args, name)
    if not isinstance(value, str):
        raise ConfigurationError(f"Invalid CLI argument: {name}")
    return value


def _arg_int(args: argparse.Namespace, name: str, default: int = 0) -> int:
    value: object = getattr(args, name, default)
    if type(value) is not int:
        raise ConfigurationError(f"Invalid CLI argument: {name}")
    return value


def _arg_bool(args: argparse.Namespace, name: str) -> bool:
    return bool(getattr(args, name, False))


def _is_object_tuple(value: object) -> TypeGuard[tuple[object, ...]]:
    return isinstance(value, tuple)


def _arg_str_tuple(args: argparse.Namespace, name: str) -> tuple[str, ...] | None:
    value: object = getattr(args, name, None)
    if value is None:
        return None
    if not _is_object_tuple(value):
        raise ConfigurationError(f"Invalid CLI argument: {name}")
    items: list[str] = []
    for item in value:
        if not isinstance(item, str):
            raise ConfigurationError(f"Invalid CLI argument: {name}")
        items.append(item)
    return tuple(items)


def _arg_uuid(args: argparse.Namespace, name: str) -> UUID | None:
    value: object = getattr(args, name, None)
    if value is None:
        return None
    if not isinstance(value, UUID):
        raise ConfigurationError(f"Invalid CLI argument: {name}")
    return value


def _log_config_error(logger: Logger, message: str, *, error_code: str | None = None) -> None:
    if error_code is None:
        logger.error("configuration.invalid", message)
    else:
        logger.error("configuration.invalid", message, error_code=error_code)


def _load_cli_context(
    args: argparse.Namespace, env: Mapping[str, str] | None
) -> tuple[dict[str, str], Settings, tuple[str, ...]]:
    command = _arg_str(args, "command")
    process = load_environment(env)
    settings = load_settings(
        process,
        require_database=command in ("refresh", "scheduled", *_EMBEDDING_COMMANDS)
        or _arg_bool(args, "require_database"),
    )
    chains = _arg_str_tuple(args, "chains") or settings.enabled_chains
    if any(chain not in settings.enabled_chains for chain in chains):
        raise ConfigurationError("Requested chains must be enabled in ENABLED_CHAINS")
    return process, settings, chains


def _resolve_connection_factory(
    connection_factory: ConnectionFactory | None,
    settings: Settings,
    process: Mapping[str, str],
    logger: Logger,
) -> ConnectionFactory | None:
    if connection_factory is not None:
        return connection_factory
    try:
        return make_connection_factory(settings.database_url or "", env=process)
    except DatabaseConnectionError as error:
        _log_config_error(
            logger, "Database connection configuration is invalid", error_code=str(error)
        )
        return None


def _dispatch_embedding_command(
    command: str,
    args: argparse.Namespace,
    connect: ConnectionFactory,
    process: Mapping[str, str],
    settings: Settings,
    logger: Logger,
) -> int:
    if command in _COUNTRY_COMMANDS:
        return run_country_operation(
            connect,
            process,
            logger,
            audit=command == "embeddings-audit-country",
            page_size=_arg_int(args, "page_size"),
            pages=_arg_int(args, "pages", 1),
            after=_arg_int(args, "after", 0),
        )
    if command == "embeddings-backfill":
        return run_embedding_backfill(
            connect,
            logger,
            pages=None if _arg_bool(args, "all") else _arg_int(args, "pages"),
            page_size=_arg_int(args, "page_size"),
            restart=_arg_bool(args, "restart"),
            embedding=settings.embedding,
        )
    if command == "embeddings-backfill-by-name":
        name_terms = _arg_str_tuple(args, "name_terms") or ()
        return run_filtered_backfill(
            connect,
            process,
            settings.embedding_batch_size,
            logger,
            name_terms=name_terms,
            dry_run=_arg_bool(args, "dry_run"),
            contract=settings.embedding.contract,
        )
    return run_embedding_drain(
        connect,
        process,
        settings.embedding_batch_size,
        logger,
        limit=None if _arg_bool(args, "all_due") else _arg_int(args, "limit"),
        time_budget=_arg_int(args, "time_budget_seconds"),
    )


def _dispatch_refresh_command(
    command: str,
    run_id: UUID | None,
    process: Mapping[str, str],
    settings: Settings,
    logger: Logger,
    provider_factory: ProviderFactory | None,
    connection_factory: ConnectionFactory | None,
) -> int:
    execution_id = process.get("GITHUB_RUN_ID", "")
    attempt = process.get("GITHUB_RUN_ATTEMPT", "1")
    if not re.fullmatch(r"[0-9]{1,30}", execution_id) or not re.fullmatch(r"[0-9]{1,10}", attempt):
        logger.error("configuration.invalid", "GitHub execution correlation is required")
        return 2
    connect = _resolve_connection_factory(connection_factory, settings, process, logger)
    if connect is None:
        return 2
    resolved_provider: ProviderFactory = (
        PublishedProvider if provider_factory is None else provider_factory
    )
    with _cancel_on_sigterm() as cancelled:
        after_publication: Callable[[], int] | None = None
        if process.get("EMBEDDING_DRAIN_AFTER_REFRESH") == "1":

            def _drain_after() -> int:
                return run_embedding_drain(
                    connect,
                    process,
                    settings.embedding_batch_size,
                    logger,
                    cancelled=cancelled.is_set,
                )

            after_publication = _drain_after
        if command == "refresh":
            return run_manual(
                run_id,
                execution_id=f"{execution_id}:{attempt}",
                settings=settings,
                connection_factory=connect,
                provider_factory=resolved_provider,
                logger=logger,
                cancelled=cancelled,
                after_publication=after_publication,
            )
        return run_scheduled(
            execution_id=f"{execution_id}:{attempt}",
            settings=settings,
            connection_factory=connect,
            provider_factory=resolved_provider,
            logger=logger,
            cancelled=cancelled,
            after_publication=after_publication,
        )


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
        process, settings, chains = _load_cli_context(args, env)
    except (ConfigurationError, EnvironmentFileError) as error:
        logger = create_logger(transport=transport)
        try:
            _log_config_error(logger, str(error))
            return 2
        finally:
            logger.flush()
    command = _arg_str(args, "command")
    run_id = _arg_uuid(args, "run_id") if command == "refresh" else None
    logger = create_logger(
        level=settings.log_level,
        environment=settings.log_env,
        version=settings.app_version,
        transport=transport,
    ).child(
        entry_point=command,
        **({"run_id": str(run_id)} if run_id is not None else {}),
    )
    try:
        if command == "check-config":
            logger.info(
                "configuration.validated", "Process configuration is valid", chain_count=len(chains)
            )
            return 0
        if command == "probe":
            from .providers.trial import run_probe

            return run_probe(chains, settings, logger, max_branches=_arg_int(args, "max_branches"))
        if command == "pilot":
            from .pilot import run_pilot

            return run_pilot(chains, settings, logger, provider_factory or PublishedProvider)
        if command in _EMBEDDING_COMMANDS:
            connect = _resolve_connection_factory(connection_factory, settings, process, logger)
            if connect is None:
                return 2
            return _dispatch_embedding_command(command, args, connect, process, settings, logger)
        if command in ("refresh", "scheduled"):
            return _dispatch_refresh_command(
                command, run_id, process, settings, logger, provider_factory, connection_factory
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
