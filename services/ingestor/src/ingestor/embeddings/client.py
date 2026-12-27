import re
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from itertools import batched
from math import hypot, isfinite
from typing import TypeGuard

import httpx

from .remote import RemoteError, post_json_api_key
from .text import CONTRACT, GEMINI_2_MODEL, EmbeddingContract, document_text

_FLOAT32_MAX = float.fromhex("0x1.fffffep127")
_MODEL_SLUG = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9._-]*")
_DEFAULT_BATCH_SIZE = 100


@dataclass(frozen=True, slots=True)
class Vectors:
    values: tuple[float, ...] = field(repr=False)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _is_object_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _vector(values: object, contract: EmbeddingContract) -> Vectors:
    if not _is_object_list(values) or len(values) != contract.dimensions:
        raise RemoteError("GEMINI_VECTOR_INVALID")
    floats: list[float] = []
    for value in values:
        if (
            type(value) not in (int, float)
            or not isinstance(value, (int, float))
            or not isfinite(value)
            or abs(value) > _FLOAT32_MAX
        ):
            raise RemoteError("GEMINI_VECTOR_INVALID")
        floats.append(float(value))
    vector = tuple(floats)
    norm = hypot(*vector)
    if norm == 0.0:
        raise RemoteError("GEMINI_VECTOR_INVALID")
    return Vectors(tuple(value / norm for value in vector))


def _request(passage: str, contract: EmbeddingContract) -> dict[str, object]:
    request: dict[str, object] = {
        "model": f"models/{contract.model}",
        "content": {"parts": [{"text": document_text(passage, contract)}]},
        "outputDimensionality": contract.dimensions,
    }
    if contract.model != GEMINI_2_MODEL:
        request["taskType"] = contract.task
    return request


class GeminiEmbedder:
    def __init__(
        self,
        client: httpx.Client,
        api_key: str,
        base_url: str,
        batch_size: int = _DEFAULT_BATCH_SIZE,
    ) -> None:
        self._client = client
        self._api_key = api_key
        self._base_url = base_url.rstrip("/")
        self._batch_size = batch_size

    def embed(self, passages: Iterable[str]) -> Iterator[Vectors]:
        for batch in batched(passages, self._batch_size):
            yield from self.embed_batch(batch)

    def embed_batch(
        self, passages: Sequence[str], contract: EmbeddingContract = CONTRACT
    ) -> tuple[Vectors, ...]:
        if not passages:
            return ()
        if _MODEL_SLUG.fullmatch(contract.model) is None:
            raise RemoteError("GEMINI_MODEL_INVALID", kind="pause")
        requests = [_request(passage, contract) for passage in passages]
        url = f"{self._base_url}/models/{contract.model}:batchEmbedContents"
        data = post_json_api_key(self._client, url, self._api_key, {"requests": requests}, "GEMINI")
        embeddings = data.get("embeddings")
        if not _is_object_list(embeddings) or len(embeddings) != len(passages):
            raise RemoteError("GEMINI_RESPONSE_INVALID")
        ordered: list[Vectors] = []
        for entry in embeddings:
            if not _is_object_dict(entry):
                raise RemoteError("GEMINI_RESPONSE_INVALID")
            ordered.append(_vector(entry.get("values"), contract))
        return tuple(ordered)


NvidiaEmbedder = GeminiEmbedder
