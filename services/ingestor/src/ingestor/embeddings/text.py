"""Canonical passage text and the contract used to detect changed inputs."""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass


@dataclass(frozen=True)
class EmbeddingContract:
    text_version: int = 1
    model: str = "nvidia/nemotron-3.5-embed-8b"
    input_type: str = "passage"
    dimensions: int = 2048
    short_dimensions: int = 768


CONTRACT = EmbeddingContract()


def embedding_text(fields: Mapping[str, str | None]) -> str | None:
    def normalized(name: str) -> str:
        return " ".join((fields.get(name) or "").split())

    title = normalized("item_name")
    description = normalized("manufacture_item_description")
    if not (title or description):
        return None

    manufacturer = normalized("manufacture_name")
    package = " ".join(filter(None, (normalized("quantity"), normalized("unit_qty"))))
    if description == title:
        description = ""
    return "\n".join(filter(None, (title, manufacturer, description, package)))


def fingerprint(text: str, contract: EmbeddingContract = CONTRACT) -> str:
    payload = json.dumps(
        {"text": text, **asdict(contract)},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
