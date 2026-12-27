import pytest

from ingestor.config import (
    ConfigurationError,
    load_embedding_service_settings,
    load_embedding_settings,
    load_settings,
)
from ingestor.embeddings.text import CONTRACT

EMBEDDING_ENV = {
    "ZILLIZ_URI": "https://cluster.example.test",
    "ZILLIZ_TOKEN": "synthetic-zilliz-token",
    "ZILLIZ_COLLECTION": "products",
    "EMBEDDING_API_KEY": "synthetic-embedding-key",
}


def test_embedding_settings_default_to_the_gemini_contract_and_full_backfill() -> None:
    settings = load_embedding_settings({})
    assert settings.contract == CONTRACT
    assert settings.contract.model == "gemini-embedding-2"
    assert settings.contract.dimensions == 768
    assert settings.concurrency == 1
    assert settings.name_terms == ()
    assert load_settings({}).embedding_batch_size == 100


def test_embedding_settings_preserve_field_order_and_normalize_whole_words() -> None:
    settings = load_embedding_settings(
        {
            "EMBEDDING_MODEL": " another-model ",
            "EMBEDDING_DIMENSIONS": "1536",
            "EMBEDDING_CONCURRENCY": "4",
            "EMBEDDING_PRODUCT_FIELDS": "unit_qty, item_name",
            "EMBEDDING_REVISION": "2",
            "EMBEDDING_BACKFILL_NAME_TERMS": "Milk, חלב, MILK",
        }
    )
    assert settings.contract.model == "another-model"
    assert settings.contract.dimensions == 1536
    assert settings.concurrency == 4
    assert settings.contract.product_fields == ("unit_qty", "item_name")
    assert settings.contract.revision == 2
    assert settings.name_terms == ("milk", "חלב")


@pytest.mark.parametrize(
    "name,value",
    [
        ("EMBEDDING_MODEL", ""),
        ("EMBEDDING_MODEL", "https://example.test/model"),
        ("EMBEDDING_MODEL", "models/gemini-embedding-2"),
        ("EMBEDDING_MODEL", "vendor/model"),
        ("EMBEDDING_MODEL", "gemini embedding-2"),
        ("EMBEDDING_DIMENSIONS", "127"),
        ("EMBEDDING_DIMENSIONS", "3073"),
        ("EMBEDDING_DIMENSIONS", "1.5"),
        ("EMBEDDING_DIMENSIONS", ""),
        ("EMBEDDING_CONCURRENCY", "0"),
        ("EMBEDDING_CONCURRENCY", "9"),
        ("EMBEDDING_CONCURRENCY", "1.5"),
        ("EMBEDDING_CONCURRENCY", ""),
        ("EMBEDDING_PRODUCT_FIELDS", ""),
        ("EMBEDDING_PRODUCT_FIELDS", "item_name,"),
        ("EMBEDDING_PRODUCT_FIELDS", "item_name,item_name"),
        ("EMBEDDING_PRODUCT_FIELDS", "item_name,item_price"),
        ("EMBEDDING_REVISION", "0"),
        ("EMBEDDING_REVISION", "1.5"),
        ("EMBEDDING_BACKFILL_NAME_TERMS", "whole milk"),
        ("EMBEDDING_BACKFILL_NAME_TERMS", "milk,"),
    ],
)
def test_invalid_embedding_settings_report_the_setting(name: str, value: str) -> None:
    with pytest.raises(ConfigurationError, match=name):
        load_embedding_settings({name: value})


@pytest.mark.parametrize("value", ["0", "101", "1.5", "", "synthetic-secret"])
def test_embedding_batch_size_is_bounded_to_100(value: str) -> None:
    with pytest.raises(ConfigurationError) as error:
        load_settings({"EMBEDDING_BATCH_SIZE": value})
    assert "EMBEDDING_BATCH_SIZE" in str(error.value)
    assert "synthetic-secret" not in str(error.value)


def test_embedding_dimensions_accept_the_inclusive_bounds() -> None:
    assert load_embedding_settings({"EMBEDDING_DIMENSIONS": "128"}).contract.dimensions == 128
    assert load_embedding_settings({"EMBEDDING_DIMENSIONS": "3072"}).contract.dimensions == 3072


def test_embedding_concurrency_accepts_the_inclusive_bounds() -> None:
    assert load_embedding_settings({"EMBEDDING_CONCURRENCY": "1"}).concurrency == 1
    assert load_embedding_settings({"EMBEDDING_CONCURRENCY": "8"}).concurrency == 8


def test_embedding_service_settings_require_a_trimmed_api_key() -> None:
    settings = load_embedding_service_settings(EMBEDDING_ENV | {"EMBEDDING_API_KEY": "  key  "})
    assert settings.embedding_api_key == "key"
    assert "key" not in repr(settings)
    with pytest.raises(ConfigurationError, match="EMBEDDING_API_KEY"):
        load_embedding_service_settings({**EMBEDDING_ENV, "EMBEDDING_API_KEY": "   "})
    env = dict(EMBEDDING_ENV)
    del env["EMBEDDING_API_KEY"]
    with pytest.raises(ConfigurationError, match="EMBEDDING_API_KEY"):
        load_embedding_service_settings(env)


def test_nvidia_nim_key_is_no_longer_accepted() -> None:
    env = dict(EMBEDDING_ENV)
    del env["EMBEDDING_API_KEY"]
    with pytest.raises(ConfigurationError, match="EMBEDDING_API_KEY"):
        load_embedding_service_settings(env | {"NVIDIA_NIM_KEY": "synthetic-nvidia-key"})


def test_embedding_base_url_defaults_to_google_and_strips_one_trailing_slash() -> None:
    settings = load_embedding_service_settings(EMBEDDING_ENV)
    assert settings.embedding_base_url == "https://generativelanguage.googleapis.com/v1beta"
    settings = load_embedding_service_settings(
        EMBEDDING_ENV | {"EMBEDDING_BASE_URL": "https://generativelanguage.googleapis.com/v1beta/"}
    )
    assert settings.embedding_base_url == "https://generativelanguage.googleapis.com/v1beta"


@pytest.mark.parametrize(
    "value",
    [
        "http://generativelanguage.googleapis.com/v1beta",
        "https://user:pass@generativelanguage.googleapis.com/v1beta",
        "https://user@generativelanguage.googleapis.com/v1beta",
        "https://generativelanguage.googleapis.com/v1beta?key=secret",
        "https://generativelanguage.googleapis.com/v1beta#fragment",
        "not a url",
    ],
)
def test_embedding_base_url_rejects_non_https_or_decorated_urls(value: str) -> None:
    with pytest.raises(ConfigurationError, match="EMBEDDING_BASE_URL"):
        load_embedding_service_settings(EMBEDDING_ENV | {"EMBEDDING_BASE_URL": value})


def test_defaults_are_spec_defaults_without_database_requirement() -> None:
    settings = load_settings({})
    assert settings.provider_timeout_seconds == 60
    assert settings.provider_max_decompressed_bytes == 100_000_000
    assert settings.refresh_stale_hours == 48
    assert settings.run_lease_seconds == 300
    assert settings.run_timeout_minutes == 45
    assert settings.heartbeat_seconds == 30
    assert len(settings.enabled_chains) == 9
    assert "shufersal" in settings.enabled_chains
    assert "carrefour" not in settings.enabled_chains
    assert settings.log_provider == "console"
    assert settings.log_level == "info"


def test_database_configuration_never_appears_in_repr_or_validation_errors() -> None:
    url = "postgresql://worker:synthetic-secret@db.example.test/catalog"
    settings = load_settings({"DATABASE_URL": url}, require_database=True)
    assert settings.database_url == url
    assert "synthetic-secret" not in repr(settings)
    with pytest.raises(ConfigurationError) as error:
        load_settings({"DATABASE_URL": "invalid-synthetic-secret"}, require_database=True)
    assert "DATABASE_URL" in str(error.value)
    assert "synthetic-secret" not in str(error.value)


def test_missing_required_database_reports_only_setting_name() -> None:
    with pytest.raises(ConfigurationError, match="DATABASE_URL"):
        load_settings({}, require_database=True)


@pytest.mark.parametrize(
    "name",
    [
        "PROVIDER_TIMEOUT_SECONDS",
        "PROVIDER_MAX_DECOMPRESSED_BYTES",
        "REFRESH_STALE_HOURS",
        "RUN_LEASE_SECONDS",
        "RUN_TIMEOUT_MINUTES",
        "HEARTBEAT_SECONDS",
    ],
)
@pytest.mark.parametrize("value", ["0", "-1", "NaN", "1.5", "", "synthetic-secret"])
def test_invalid_limits_are_rejected_without_echoing_values(name: str, value: str) -> None:
    with pytest.raises(ConfigurationError) as error:
        load_settings({name: value})
    assert name in str(error.value)
    assert "synthetic-secret" not in str(error.value)


def test_heartbeat_must_fit_inside_lease() -> None:
    with pytest.raises(ConfigurationError, match="HEARTBEAT_SECONDS"):
        load_settings({"RUN_LEASE_SECONDS": "30"})


@pytest.mark.parametrize(
    "name,value", [("RUN_LEASE_SECONDS", "301"), ("RUN_TIMEOUT_MINUTES", "46")]
)
def test_startup_rejects_limits_the_worker_cannot_honor(name: str, value: str) -> None:
    with pytest.raises(ConfigurationError, match=name):
        load_settings({name: value})


@pytest.mark.parametrize("value", ["", "unknown", "shufersal,shufersal"])
def test_enabled_chains_reject_empty_unknown_and_duplicate_ids(value: str) -> None:
    with pytest.raises(ConfigurationError, match="ENABLED_CHAINS"):
        load_settings({"ENABLED_CHAINS": value})


def test_chain_subset_and_version_fallback() -> None:
    settings = load_settings({"ENABLED_CHAINS": "shufersal,carrefour", "GITHUB_SHA": "commit"})
    assert settings.enabled_chains == ("shufersal", "carrefour")
    assert settings.app_version == "commit"
    assert (
        load_settings({"GITHUB_SHA": "commit", "APP_VERSION": "release"}).app_version == "release"
    )


@pytest.mark.parametrize("name", ["LOG_LEVEL", "LOG_PROVIDER"])
def test_unsupported_logging_settings_fail_explicitly(name: str) -> None:
    with pytest.raises(ConfigurationError, match=name):
        load_settings({name: "unsupported"})
