from pathlib import Path
from typing import TypedDict

import pytest

from ingestor.normalization import normalize_name, tokenize
from tests.helpers import as_dict, as_list, json_dict, str_field


class _NormalizationCase(TypedDict):
    input: str
    normalized: str
    tokens: list[str]


def _load_cases() -> list[_NormalizationCase]:
    raw = json_dict(
        (Path(__file__).resolve().parents[4] / "contracts/fixtures/normalization.json").read_text(
            encoding="utf-8"
        )
    )
    cases: list[_NormalizationCase] = []
    for entry in as_list(raw["cases"]):
        item = as_dict(entry)
        tokens: list[str] = []
        for token in as_list(item["tokens"]):
            assert isinstance(token, str)
            tokens.append(token)
        cases.append(
            {
                "input": str_field(item, "input"),
                "normalized": str_field(item, "normalized"),
                "tokens": tokens,
            }
        )
    return cases


CASES = _load_cases()


@pytest.mark.parametrize("case", CASES)
def test_normalization_matches_pinned_backend_javascript(case: _NormalizationCase) -> None:
    assert normalize_name(case["input"]) == case["normalized"]
    assert list(tokenize(case["input"])) == case["tokens"]
