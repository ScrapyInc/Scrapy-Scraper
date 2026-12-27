import hashlib
import json
from collections.abc import Mapping
from dataclasses import asdict, dataclass
from itertools import groupby
from typing import TypeGuard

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


def _is_object_mapping(value: object) -> TypeGuard[Mapping[object, object]]:
    return isinstance(value, Mapping)


def _is_object_seq(value: object) -> TypeGuard[list[object] | tuple[object, ...]]:
    return isinstance(value, (list, tuple))


def contract_from_record(record: object) -> EmbeddingContract:
    if record is None:
        return CONTRACT
    if not _is_object_mapping(record):
        raise TypeError("Embedding contract record must be a mapping")
    text_version = record.get("text_version", CONTRACT.text_version)
    model = record.get("model", CONTRACT.model)
    task = record.get("task", CONTRACT.task)
    dimensions = record.get("dimensions", CONTRACT.dimensions)
    raw_fields = record.get("product_fields", CONTRACT.product_fields)
    revision = record.get("revision", CONTRACT.revision)
    if (
        type(text_version) is not int
        or not isinstance(model, str)
        or not isinstance(task, str)
        or type(dimensions) is not int
        or not _is_object_seq(raw_fields)
        or any(not isinstance(item, str) for item in raw_fields)
        or type(revision) is not int
    ):
        raise TypeError("Invalid embedding contract record")
    product_fields = tuple(item for item in raw_fields if isinstance(item, str))
    return EmbeddingContract(
        text_version=text_version,
        model=model,
        task=task,
        dimensions=dimensions,
        product_fields=product_fields,
        revision=revision,
    )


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
