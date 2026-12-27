from dataclasses import replace
from pathlib import Path

import pytest

from ingestor import config
from ingestor.chains import CHAINS, FEEDS, Chain, Feed
from ingestor.config import ConfigurationError, load_settings
from tests.helpers import as_dict, as_list, json_dict, str_field

CONTRACTS = Path(__file__).resolve().parents[4] / "contracts"


def test_two_markets_resolve_to_distinct_chains(monkeypatch: pytest.MonkeyPatch) -> None:
    path = CONTRACTS / "fixtures/market-identities.json"
    fixture = json_dict(path.read_text(encoding="utf-8"))
    chains = tuple(
        Chain(str_field(row, "id"), "Carrefour", str_field(row, "countryCode"))
        for row in (as_dict(item) for item in as_list(fixture["chains"]))
    )
    feeds = tuple(
        Feed(str_field(row, "id"), str_field(row, "chainId"), str_field(row, "countryCode"))
        for row in (as_dict(item) for item in as_list(fixture["feeds"]))
    )
    monkeypatch.setattr(config, "CHAINS", chains)
    monkeypatch.setattr(config, "FEEDS", feeds)

    settings = load_settings({})

    assert settings.market_manifest() == fixture
    assert settings.feed("il-price") == Feed("il-price", "carrefour", "IL")
    assert settings.feed("es-price") == Feed("es-price", "carrefour-es", "ES")
    assert settings.enabled_chains == ("carrefour-es",)


def test_published_manifest_matches_configured_feeds() -> None:
    settings = load_settings({})
    manifest = json_dict((CONTRACTS / "market-identities.json").read_text(encoding="utf-8"))
    assert settings.market_manifest() == manifest
    assert {chain.country_code for chain in CHAINS} == {"IL"}
    assert {feed.chain_id for feed in FEEDS} == set(settings.enabled_chains)
    assert "carrefour" not in settings.enabled_chains


def test_adding_feed_preserves_every_existing_assignment(monkeypatch: pytest.MonkeyPatch) -> None:
    previous = load_settings({})
    new_feed = Feed("shufersal-extra", "shufersal", "IL")
    monkeypatch.setattr(config, "FEEDS", (*FEEDS, new_feed))

    settings = load_settings({})

    assert all(settings.feed(feed.id) == previous.feed(feed.id) for feed in FEEDS)
    assert settings.feed(new_feed.id) == new_feed


def test_enabled_chain_requires_a_feed_assignment(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(config, "FEEDS", tuple(feed for feed in FEEDS if feed.id != "shufersal"))
    with pytest.raises(ConfigurationError, match="requires a market feed assignment"):
        load_settings({"ENABLED_CHAINS": "shufersal"})


@pytest.mark.parametrize(
    "feed,error",
    [
        (Feed("shufersal", "shufersal", "IL"), "duplicate feed"),
        (Feed("extra", "unknown", "IL"), "unknown chain"),
        (Feed("extra", "shufersal", "ES"), "country mismatch"),
        (Feed("extra", "shufersal", ""), "country code"),
        (Feed("extra", "shufersal", "il"), "country code"),
    ],
)
def test_all_feed_assignments_are_validated_on_load(
    monkeypatch: pytest.MonkeyPatch, feed: Feed, error: str
) -> None:
    monkeypatch.setattr(config, "FEEDS", (*FEEDS, feed))
    with pytest.raises(ConfigurationError, match=error):
        load_settings({"ENABLED_CHAINS": "victory"})


@pytest.mark.parametrize(
    "chains,error",
    [
        ((*CHAINS, replace(CHAINS[0], country_code="ES")), "duplicate chain"),
        ((replace(CHAINS[0], country_code=""), *CHAINS[1:]), "country code"),
    ],
)
def test_all_chain_identities_are_validated_on_load(
    monkeypatch: pytest.MonkeyPatch, chains: tuple[Chain, ...], error: str
) -> None:
    monkeypatch.setattr(config, "CHAINS", chains)
    with pytest.raises(ConfigurationError, match=error):
        load_settings({})
