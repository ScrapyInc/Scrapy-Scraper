"""Validate explicitly supplied process settings without opening configuration files."""

import os
import re
from collections.abc import Mapping
from dataclasses import dataclass, field
from urllib.parse import urlsplit

from .chains import CHAINS, DEFERRED_CHAIN_IDS, FEEDS, Chain, Feed
from .embeddings.text import CONTRACT, DEFAULT_PRODUCT_FIELDS, EmbeddingContract
from .normalization import tokenize


class ConfigurationError(ValueError):
    """A setting is missing or invalid; messages contain names, never values."""


@dataclass(frozen=True, slots=True)
class EmbeddingSettings:
    contract: EmbeddingContract = CONTRACT
    name_terms: tuple[str, ...] = ()
    concurrency: int = 1


@dataclass(frozen=True, slots=True)
class Settings:
    database_url: str | None = field(repr=False)
    enabled_chains: tuple[str, ...]
    provider_timeout_seconds: int
    provider_max_decompressed_bytes: int
    refresh_stale_hours: int
    run_lease_seconds: int
    run_timeout_minutes: int
    heartbeat_seconds: int
    log_provider: str
    log_level: str
    log_env: str
    app_version: str
    chains: tuple[Chain, ...]
    feeds: tuple[Feed, ...]
    embedding_batch_size: int = 100
    embedding: EmbeddingSettings = field(default_factory=EmbeddingSettings)

    def feed(self, feed_id: str) -> Feed:
        for feed in self.feeds:
            if feed.id == feed_id:
                return feed
        raise ConfigurationError("Market identities contain no assignment for the requested feed")

    def publication_feed(self, chain_id: str) -> Feed:
        matches = [feed for feed in self.feeds if feed.chain_id == chain_id]
        if len(matches) == 1:
            return matches[0]
        for feed in matches:
            if feed.id == chain_id:
                return feed
        raise ConfigurationError("The requested chain requires one default publication feed")

    def market_manifest(self) -> dict:
        return {
            "schemaVersion": 1,
            "chains": [{"id": c.id, "countryCode": c.country_code} for c in self.chains],
            "feeds": [
                {"id": f.id, "chainId": f.chain_id, "countryCode": f.country_code}
                for f in self.feeds
            ],
        }


def _validate_market_identities(chains: tuple[Chain, ...], feeds: tuple[Feed, ...]) -> None:
    country_by_chain = {chain.id: chain.country_code for chain in chains}
    if len(country_by_chain) != len(chains):
        raise ConfigurationError("Market identities contain a duplicate chain ID")
    if len({feed.id for feed in feeds}) != len(feeds):
        raise ConfigurationError("Market identities contain a duplicate feed ID")
    for identity in (*chains, *feeds):
        if not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", identity.id):
            raise ConfigurationError("Market identities require canonical chain and feed IDs")
        if not isinstance(identity.country_code, str) or not re.fullmatch(
            r"[A-Z]{2}", identity.country_code
        ):
            raise ConfigurationError("Market identities require a canonical country code")
    for feed in feeds:
        if feed.chain_id not in country_by_chain:
            raise ConfigurationError("Market identities assign a feed to an unknown chain")
        if feed.country_code != country_by_chain[feed.chain_id]:
            raise ConfigurationError("Market identities contain a feed and chain country mismatch")


def _positive(
    env: Mapping[str, str], name: str, default: int, *, maximum: int | None = None
) -> int:
    try:
        value = int(env.get(name, str(default)))
        if value <= 0 or (maximum is not None and value > maximum):
            raise ValueError
        return value
    except ValueError:
        limit = f" no greater than {maximum}" if maximum is not None else ""
        raise ConfigurationError(f"{name} must be a positive integer{limit}") from None


def _bounded_integer(
    env: Mapping[str, str], name: str, default: int, minimum: int, maximum: int
) -> int:
    try:
        value = int(env.get(name, str(default)))
        if value < minimum or value > maximum:
            raise ValueError
        return value
    except ValueError:
        raise ConfigurationError(
            f"{name} must be an integer between {minimum} and {maximum}"
        ) from None


def parse_embedding_name_terms(value: str) -> tuple[str, ...]:
    groups = [tokenize(part) for part in value.split(",")]
    if any(len(group) != 1 for group in groups):
        raise ValueError("Provide a comma-separated list of single name tokens")
    return tuple(dict.fromkeys(group[0] for group in groups))


def load_embedding_settings(env: Mapping[str, str]) -> EmbeddingSettings:
    model = env.get("EMBEDDING_MODEL", CONTRACT.model).strip()
    if not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]*", model):
        raise ConfigurationError("EMBEDDING_MODEL must be a valid model identifier")

    dimensions = _bounded_integer(env, "EMBEDDING_DIMENSIONS", CONTRACT.dimensions, 128, 3072)
    concurrency = _bounded_integer(env, "EMBEDDING_CONCURRENCY", 1, 1, 8)

    field_list = env.get("EMBEDDING_PRODUCT_FIELDS", ",".join(DEFAULT_PRODUCT_FIELDS))
    product_fields = tuple(name.strip() for name in field_list.split(","))
    if len(set(product_fields)) != len(product_fields) or any(
        name not in DEFAULT_PRODUCT_FIELDS for name in product_fields
    ):
        raise ConfigurationError("EMBEDDING_PRODUCT_FIELDS must contain distinct supported fields")

    revision = _positive(env, "EMBEDDING_REVISION", CONTRACT.revision)
    terms = env.get("EMBEDDING_BACKFILL_NAME_TERMS", "").strip()
    try:
        name_terms = parse_embedding_name_terms(terms) if terms else ()
    except ValueError:
        raise ConfigurationError(
            "EMBEDDING_BACKFILL_NAME_TERMS must contain comma-separated single name tokens"
        ) from None
    return EmbeddingSettings(
        EmbeddingContract(
            model=model, product_fields=product_fields, revision=revision, dimensions=dimensions
        ),
        name_terms,
        concurrency,
    )


def load_settings(
    env: Mapping[str, str] | None = None, *, require_database: bool = False
) -> Settings:
    env = os.environ if env is None else env
    _validate_market_identities(CHAINS, FEEDS)
    database_url = env.get("DATABASE_URL")
    if require_database and not database_url:
        raise ConfigurationError("DATABASE_URL is required")
    if database_url:
        try:
            parsed = urlsplit(database_url)
            valid = parsed.scheme in ("postgres", "postgresql") and parsed.hostname and parsed.path
            if not valid or not parsed.path.strip("/") or parsed.fragment:
                raise ValueError
            _ = parsed.port
        except ValueError:
            raise ConfigurationError("DATABASE_URL must be a PostgreSQL connection URL") from None
    known_chains = tuple(chain.id for chain in CHAINS)
    default_chains = tuple(chain for chain in known_chains if chain not in DEFERRED_CHAIN_IDS)
    enabled = tuple(
        part.strip() for part in env.get("ENABLED_CHAINS", ",".join(default_chains)).split(",")
    )
    if (
        not enabled
        or len(set(enabled)) != len(enabled)
        or any(c not in known_chains for c in enabled)
    ):
        raise ConfigurationError("ENABLED_CHAINS must contain distinct configured chain IDs")
    if set(enabled) - DEFERRED_CHAIN_IDS - {feed.chain_id for feed in FEEDS}:
        raise ConfigurationError("Every enabled chain requires a market feed assignment")
    level = env.get("LOG_LEVEL", "info")
    if level not in ("debug", "info", "warn", "error", "fatal"):
        raise ConfigurationError("LOG_LEVEL is unsupported")
    provider = env.get("LOG_PROVIDER", "console")
    if provider != "console":
        raise ConfigurationError("LOG_PROVIDER is unsupported; use console")
    lease = _positive(env, "RUN_LEASE_SECONDS", 300, maximum=300)
    heartbeat = _positive(env, "HEARTBEAT_SECONDS", 30)
    if heartbeat >= lease:
        raise ConfigurationError("HEARTBEAT_SECONDS must be less than RUN_LEASE_SECONDS")
    return Settings(
        database_url=database_url,
        enabled_chains=enabled,
        provider_timeout_seconds=_positive(env, "PROVIDER_TIMEOUT_SECONDS", 60),
        provider_max_decompressed_bytes=_positive(
            env, "PROVIDER_MAX_DECOMPRESSED_BYTES", 100_000_000
        ),
        refresh_stale_hours=_positive(env, "REFRESH_STALE_HOURS", 48),
        run_lease_seconds=lease,
        run_timeout_minutes=_positive(env, "RUN_TIMEOUT_MINUTES", 45, maximum=45),
        heartbeat_seconds=heartbeat,
        log_provider=provider,
        log_level=level,
        log_env=env.get("LOG_ENV", "development"),
        app_version=env.get("APP_VERSION") or env.get("GITHUB_SHA") or "unknown",
        chains=CHAINS,
        feeds=FEEDS,
        embedding_batch_size=_positive(env, "EMBEDDING_BATCH_SIZE", 100, maximum=100),
        embedding=load_embedding_settings(env),
    )


@dataclass(frozen=True, slots=True)
class VectorStoreSettings:
    zilliz_uri: str = field(repr=False)
    zilliz_token: str = field(repr=False)
    zilliz_collection: str


@dataclass(frozen=True, slots=True)
class EmbeddingServiceSettings(VectorStoreSettings):
    embedding_api_key: str = field(repr=False)
    embedding_base_url: str = "https://generativelanguage.googleapis.com/v1beta"


def _required(env: Mapping[str, str], name: str) -> str:
    value = env.get(name, "").strip()
    if not value:
        raise ConfigurationError(f"{name} is required")
    return value


def load_vector_store_settings(env: Mapping[str, str]) -> VectorStoreSettings:
    zilliz_uri = _required(env, "ZILLIZ_URI")
    try:
        parsed = urlsplit(zilliz_uri)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.query
            or parsed.fragment
            or parsed.path not in ("", "/")
            or any(char.isspace() for char in zilliz_uri)
        ):
            raise ValueError
        _ = parsed.port
    except ValueError:
        raise ConfigurationError("ZILLIZ_URI must be an HTTPS cluster endpoint") from None
    return VectorStoreSettings(
        zilliz_uri.rstrip("/"), _required(env, "ZILLIZ_TOKEN"), _required(env, "ZILLIZ_COLLECTION")
    )


def load_embedding_base_url(env: Mapping[str, str]) -> str:
    value = env.get(
        "EMBEDDING_BASE_URL", "https://generativelanguage.googleapis.com/v1beta"
    ).strip()
    if value.endswith("/"):
        value = value[:-1]
    try:
        parsed = urlsplit(value)
        if (
            parsed.scheme != "https"
            or not parsed.hostname
            or parsed.username is not None
            or parsed.password is not None
            or parsed.query
            or parsed.fragment
            or any(char.isspace() for char in value)
        ):
            raise ValueError
        _ = parsed.port
    except ValueError:
        raise ConfigurationError(
            "EMBEDDING_BASE_URL must be an HTTPS base URL without credentials, query, or fragment"
        ) from None
    return value


def load_embedding_service_settings(env: Mapping[str, str]) -> EmbeddingServiceSettings:
    api_key = _required(env, "EMBEDDING_API_KEY")
    base_url = load_embedding_base_url(env)
    store = load_vector_store_settings(env)
    return EmbeddingServiceSettings(
        store.zilliz_uri, store.zilliz_token, store.zilliz_collection, api_key, base_url
    )
