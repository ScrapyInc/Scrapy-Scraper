"""Canonical passage text and the contract used to detect changed inputs."""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from itertools import groupby

DEFAULT_PRODUCT_FIELDS = (
    "item_name",
    "manufacture_name",
    "manufacture_item_description",
    "quantity",
    "unit_qty",
)
_PACKAGE_FIELDS = {"quantity", "unit_qty"}


@dataclass(frozen=True)
class EmbeddingContract:
    text_version: int = 1
    model: str = "nvidia/nemotron-3.5-embed-8b"
    input_type: str = "passage"
    dimensions: int = 2048
    short_dimensions: int = 768
    product_fields: tuple[str, ...] = DEFAULT_PRODUCT_FIELDS
    revision: int = 1


CONTRACT = EmbeddingContract()


def contract_from_record(record: dict | None) -> EmbeddingContract:
    if record is None:
        return CONTRACT
    return EmbeddingContract(**(record | {"product_fields": tuple(record["product_fields"])}))


def embedding_text(
    fields: Mapping[str, str | None], contract: EmbeddingContract = CONTRACT
) -> str | None:
    def normalized(name: str) -> str:
        return " ".join((fields.get(name) or "").split())

    title = normalized("item_name")
    description = normalized("manufacture_item_description")
    if not (title or description):
        return None

    values = {name: normalized(name) for name in contract.product_fields}
    if description == title and "item_name" in values:
        values.pop("manufacture_item_description", None)

    components: list[str] = []
    for is_package, names in groupby(contract.product_fields, _PACKAGE_FIELDS.__contains__):
        parts = [values[name] for name in names if values.get(name)]
        if is_package:
            parts = [" ".join(parts)] if parts else []
        components.extend(parts)
    return "\n".join(components) or None


def fingerprint(text: str, contract: EmbeddingContract = CONTRACT) -> str:
    settings = asdict(contract)
    # Omit the new defaults to retain the exact payload used by existing revisions.
    if contract.product_fields == DEFAULT_PRODUCT_FIELDS:
        del settings["product_fields"]
    if contract.revision == CONTRACT.revision:
        del settings["revision"]
    payload = json.dumps(
        {"text": text, **settings},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
