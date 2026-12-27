from dataclasses import FrozenInstanceError

import pytest

from ingestor.chains import CHAINS


def test_registry_matches_exact_spec_chain_ids() -> None:
    assert {chain.id for chain in CHAINS} == {
        "shufersal",
        "carrefour",
        "rami-levy",
        "yochananof",
        "osher-ad",
        "victory",
        "mahsanei-hashuk",
        "hatzi-hinam",
        "tiv-taam",
        "keshet-teamim",
    }
    assert len(CHAINS) == 10
    assert all(chain.display_name.strip() for chain in CHAINS)


def test_chain_identity_is_immutable() -> None:
    field = "id"
    with pytest.raises(FrozenInstanceError):
        setattr(CHAINS[0], field, "different")
