"""Canonical passage text and the contract used to detect changed inputs."""

import hashlib
import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields
from itertools import groupby

DEFAULT_PRODUCT_FIELDS = (
    "item_name",
    "manufacture_name",
    "manufacture_item_description",
    "quantity",
    "unit_qty",
)
_PACKAGE_FIELDS = {"quantity", "unit_qty"}
GEMINI_2_DOCUMENT_PREFIX = "title: none | text: "
GEMINI_2_MODEL = "gemini-embedding-2"


@dataclass(frozen=True)
class EmbeddingContract:
    text_version: int = 2
    model: str = GEMINI_2_MODEL
    task: str = "RETRIEVAL_DOCUMENT"
    dimensions: int = 768
    product_fields: tuple[str, ...] = DEFAULT_PRODUCT_FIELDS
    revision: int = 1


CONTRACT = EmbeddingContract()


def contract_from_record(record: dict | None) -> EmbeddingContract:
    if record is None:
        return CONTRACT
    known = {field.name for field in fields(EmbeddingContract)}
    data = {key: value for key, value in record.items() if key in known}
    if "product_fields" in data:
        data["product_fields"] = tuple(data["product_fields"])
    return EmbeddingContract(**data)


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


def document_text(passage: str, contract: EmbeddingContract = CONTRACT) -> str:
    """Render the exact text sent to the embedding API for a canonical passage."""
    if contract.model == GEMINI_2_MODEL:
        return f"{GEMINI_2_DOCUMENT_PREFIX}{passage}"
    return passage


def fingerprint(text: str, contract: EmbeddingContract = CONTRACT) -> str:
    payload = json.dumps(
        {"text": text, **asdict(contract)},
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()
