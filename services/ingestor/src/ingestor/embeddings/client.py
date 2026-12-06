"""NVIDIA passage embeddings and local Matryoshka truncation."""

from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from itertools import batched
from math import hypot

import httpx

from .remote import RemoteError, post_json
from .text import CONTRACT, EmbeddingContract

_ENDPOINT = "https://integrate.api.nvidia.com/v1/embeddings"
_FLOAT32_MAX = float.fromhex("0x1.fffffep127")


@dataclass(frozen=True, slots=True)
class Vectors:
    full: tuple[float, ...] = field(repr=False)
    short: tuple[float, ...] = field(repr=False)


def _vectors(values: object, contract: EmbeddingContract) -> Vectors:
    if (
        not isinstance(values, list)
        or len(values) != contract.dimensions
        or any(
            type(value) not in (int, float) or not -_FLOAT32_MAX <= value <= _FLOAT32_MAX
            for value in values
        )
    ):
        raise RemoteError("NVIDIA_VECTOR_INVALID")
    full = tuple(map(float, values))
    prefix = full[: contract.short_dimensions]
    scale = max(map(abs, prefix))
    if scale == 0:
        raise RemoteError("NVIDIA_VECTOR_INVALID")
    scaled = tuple(value / scale for value in prefix)
    norm = hypot(*scaled)
    return Vectors(full, tuple(value / norm for value in scaled))


class NvidiaEmbedder:
    def __init__(self, client: httpx.Client, token: str, batch_size: int = 16):
        self._client = client
        self._token = token
        self._batch_size = batch_size

    def embed(self, passages: Iterable[str]) -> Iterator[Vectors]:
        for batch in batched(passages, self._batch_size):
            yield from self.embed_batch(batch)

    def embed_batch(
        self, passages: Sequence[str], contract: EmbeddingContract = CONTRACT
    ) -> tuple[Vectors, ...]:
        if not passages:
            return ()
        data = post_json(
            self._client,
            _ENDPOINT,
            self._token,
            {
                "model": contract.model,
                "input_type": contract.input_type,
                "dimensions": contract.dimensions,
                "encoding_format": "float",
                "input": list(passages),
            },
            "NVIDIA",
        ).get("data")
        if not isinstance(data, list) or len(data) != len(passages):
            raise RemoteError("NVIDIA_RESPONSE_INVALID")
        indexed: dict[int, Vectors] = {}
        for entry in data:
            if not isinstance(entry, dict):
                raise RemoteError("NVIDIA_RESPONSE_INVALID")
            index = entry.get("index")
            if type(index) is not int or not 0 <= index < len(passages) or index in indexed:
                raise RemoteError("NVIDIA_RESPONSE_INVALID")
            indexed[index] = _vectors(entry.get("embedding"), contract)
        return tuple(indexed[index] for index in range(len(passages)))
