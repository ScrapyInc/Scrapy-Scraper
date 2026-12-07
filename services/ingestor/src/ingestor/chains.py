"""Stable chain identities, independent of unverified provider mappings."""

from dataclasses import dataclass

DEFERRED_CHAIN_IDS = frozenset({"carrefour"})


@dataclass(frozen=True, slots=True)
class Chain:
    id: str
    display_name: str
    country_code: str


@dataclass(frozen=True, slots=True)
class Feed:
    id: str
    chain_id: str
    country_code: str


CHAINS: tuple[Chain, ...] = (
    Chain("shufersal", "Shufersal", "IL"),
    Chain("carrefour", "Carrefour", "IL"),
    Chain("rami-levy", "Rami Levy", "IL"),
    Chain("yochananof", "Yochananof", "IL"),
    Chain("osher-ad", "Osher Ad", "IL"),
    Chain("victory", "Victory", "IL"),
    Chain("mahsanei-hashuk", "Mahsanei HaShuk", "IL"),
    Chain("hatzi-hinam", "Hatzi Hinam", "IL"),
    Chain("tiv-taam", "Tiv Taam", "IL"),
    Chain("keshet-teamim", "Keshet Teamim", "IL"),
)

FEEDS = (
    Feed("shufersal", "shufersal", "IL"),
    Feed("rami-levy", "rami-levy", "IL"),
    Feed("yochananof", "yochananof", "IL"),
    Feed("osher-ad", "osher-ad", "IL"),
    Feed("victory", "victory", "IL"),
    Feed("mahsanei-hashuk", "mahsanei-hashuk", "IL"),
    Feed("hatzi-hinam", "hatzi-hinam", "IL"),
    Feed("tiv-taam", "tiv-taam", "IL"),
    Feed("keshet-teamim", "keshet-teamim", "IL"),
)
