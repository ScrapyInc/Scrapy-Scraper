import json
from math import hypot

import httpx
import pytest

from ingestor.config import ConfigurationError, load_settings
from ingestor.embeddings.client import NvidiaEmbedder
from ingestor.embeddings.remote import RemoteError


@pytest.mark.parametrize(
    ("env", "expected"), [({}, [16, 16, 1]), ({"EMBEDDING_BATCH_SIZE": "8"}, [8, 8, 8, 8, 1])]
)
def test_nvidia_batches_keep_duplicates_and_reorder_by_response_index(env, expected):
    sent = []

    def respond(request):
        assert request.headers["Authorization"] == "Bearer stub"
        body = json.loads(request.content)
        batch = body.pop("input")
        assert body == {
            "model": "nvidia/nemotron-3.5-embed-8b",
            "input_type": "passage",
            "dimensions": 2048,
            "encoding_format": "float",
        }
        sent.append(batch)
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": i, "embedding": [i + 1, 2] + [0] * 2045 + [9]}
                    for i in reversed(range(len(batch)))
                ]
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        embedder = NvidiaEmbedder(http, "stub", load_settings(env).embedding_batch_size)
        vectors = list(embedder.embed(["identical"] * 33))
    assert [len(batch) for batch in sent] == expected
    assert all(text == "identical" for batch in sent for text in batch)
    assert [pair.full[0] for pair in vectors] == [i + 1 for size in expected for i in range(size)]
    for pair in vectors:
        assert len(pair.full) == 2048
        assert len(pair.short) == 768
        assert hypot(*pair.short) == pytest.approx(1)
        assert pair.short[-1] == 0
        assert pair.full[-1] == 9


@pytest.mark.parametrize("value", ["0", "-1", "1.5", ""])
def test_invalid_batch_size(value):
    with pytest.raises(ConfigurationError, match="EMBEDDING_BATCH_SIZE"):
        load_settings({"EMBEDDING_BATCH_SIZE": value})


@pytest.mark.parametrize(
    ("index", "values", "error"),
    [
        (False, [1] * 2048, "NVIDIA_RESPONSE_INVALID"),
        (1, [1] * 2048, "NVIDIA_RESPONSE_INVALID"),
        (0, [1] * 2047, "NVIDIA_VECTOR_INVALID"),
        (0, [0] * 2048, "NVIDIA_VECTOR_INVALID"),
        (0, [True] * 2048, "NVIDIA_VECTOR_INVALID"),
        (0, [float("nan")] * 2048, "NVIDIA_VECTOR_INVALID"),
        (0, [float("inf")] * 2048, "NVIDIA_VECTOR_INVALID"),
    ],
)
def test_rejects_malformed_response(index, values, error):
    body = json.dumps({"data": [{"index": index, "embedding": values}]})
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(200, content=body))
    ) as http:
        with pytest.raises(RemoteError, match=error):
            NvidiaEmbedder(http, "stub").embed_batch(["one"])


def test_retry_after_and_error_response_is_sanitized():
    with httpx.Client(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(429, headers={"Retry-After": "27"}, text="private")
        )
    ) as http:
        with pytest.raises(RemoteError, match="^NVIDIA_UNAVAILABLE$") as error:
            NvidiaEmbedder(http, "stub").embed_batch(["one"])
    assert error.value.retry_after == 27
    assert error.value.http_status == 429
