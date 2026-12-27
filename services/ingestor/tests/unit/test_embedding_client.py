import json
from collections.abc import Sequence
from dataclasses import dataclass
from math import hypot

import httpx
import pytest

from ingestor.config import ConfigurationError, load_settings
from ingestor.embeddings.client import GeminiEmbedder, NvidiaEmbedder, Vectors
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.text import EmbeddingContract
from tests.helpers import as_dict, as_list, dict_field, json_dict, must

BASE_URL = "https://generativelanguage.googleapis.com/v1beta"
HEBREW_PASSAGE = "חלב 3%\nתנובה\n1 ליטר"
GEMINI_2_CONTRACT = EmbeddingContract()
GEMINI_1_CONTRACT = EmbeddingContract(model="gemini-embedding-001")


@dataclass
class _CapturedRequest:
    url: str
    method: str
    headers: httpx.Headers
    body: dict[str, object]


def gemini_response(vectors: list[list[float]]) -> httpx.Response:
    return httpx.Response(200, json={"embeddings": [{"values": vector} for vector in vectors]})


def capture(
    passages: Sequence[str],
    contract: EmbeddingContract = GEMINI_2_CONTRACT,
    response: httpx.Response | None = None,
    api_key: str = "stub-key",
) -> tuple[_CapturedRequest, tuple[Vectors, ...]]:
    seen: _CapturedRequest | None = None

    def respond(request: httpx.Request) -> httpx.Response:
        nonlocal seen
        seen = _CapturedRequest(
            url=str(request.url),
            method=request.method,
            headers=request.headers,
            body=json_dict(request.content.decode("utf-8")),
        )
        return response or gemini_response(
            [[1.0] + [0.0] * (contract.dimensions - 1)] * len(passages)
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        embedder = GeminiEmbedder(http, api_key, BASE_URL)
        result = embedder.embed_batch(passages, contract)
    return must(seen), result


def test_gemini_2_request_body_for_hebrew_passage_omits_task_type() -> None:
    seen, result = capture([HEBREW_PASSAGE])

    assert seen.method == "POST"
    assert seen.url == f"{BASE_URL}/models/gemini-embedding-2:batchEmbedContents"
    assert seen.headers["x-goog-api-key"] == "stub-key"
    assert "authorization" not in seen.headers
    assert seen.body == {
        "requests": [
            {
                "model": "models/gemini-embedding-2",
                "content": {"parts": [{"text": f"title: none | text: {HEBREW_PASSAGE}"}]},
                "outputDimensionality": 768,
            }
        ]
    }
    first_request = as_dict(as_list(seen.body["requests"])[0])
    assert "taskType" not in first_request
    assert len(result) == 1


def test_gemini_1_request_body_sends_raw_passage_with_retrieval_document() -> None:
    seen, _ = capture([HEBREW_PASSAGE], contract=GEMINI_1_CONTRACT)

    assert seen.url == f"{BASE_URL}/models/gemini-embedding-001:batchEmbedContents"
    assert seen.body == {
        "requests": [
            {
                "model": "models/gemini-embedding-001",
                "content": {"parts": [{"text": HEBREW_PASSAGE}]},
                "taskType": "RETRIEVAL_DOCUMENT",
                "outputDimensionality": 768,
            }
        ]
    }


def test_nvidia_alias_points_at_gemini_embedder() -> None:
    assert NvidiaEmbedder is GeminiEmbedder


def test_embed_batch_preserves_order_across_one_batch() -> None:
    contract = EmbeddingContract(dimensions=3)
    vectors = [[3.0, 0.0, 0.0], [0.0, 1.0, 2.0], [1.0, 1.0, 1.0]]

    seen, result = capture(
        ["חלב 3%", "תנובה", "1 ליטר"],
        contract=contract,
        response=gemini_response(vectors),
    )

    requests = [as_dict(entry) for entry in as_list(seen.body["requests"])]
    texts = [
        as_dict(as_list(dict_field(request, "content")["parts"])[0])["text"] for request in requests
    ]
    assert texts == [
        "title: none | text: חלב 3%",
        "title: none | text: תנובה",
        "title: none | text: 1 ליטר",
    ]
    assert [entry["model"] for entry in requests] == ["models/gemini-embedding-2"] * 3
    assert result[0].values == pytest.approx((1.0, 0.0, 0.0))
    assert result[1].values == pytest.approx((0.0, 1 / hypot(1.0, 2.0), 2 / hypot(1.0, 2.0)))
    assert result[2].values == pytest.approx((1 / 3**0.5,) * 3)


def test_embed_batches_by_configured_default_size() -> None:
    passages = ["identical"] * 101
    sizes: list[int] = []

    def respond(request: httpx.Request) -> httpx.Response:
        body = json_dict(request.content.decode("utf-8"))
        count = len(as_list(body["requests"]))
        sizes.append(count)
        return gemini_response([[1.0] + [0.0] * 767] * count)

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        embedder = GeminiEmbedder(
            http, "stub-key", BASE_URL, load_settings({}).embedding_batch_size
        )
        vectors = list(embedder.embed(passages))

    assert load_settings({}).embedding_batch_size == 100
    assert sizes == [100, 1]
    assert len(vectors) == 101


def test_embed_batches_by_configured_override() -> None:
    sizes: list[int] = []

    def respond(request: httpx.Request) -> httpx.Response:
        body = json_dict(request.content.decode("utf-8"))
        count = len(as_list(body["requests"]))
        sizes.append(count)
        return gemini_response([[1.0] + [0.0] * 767] * count)

    env = {"EMBEDDING_BATCH_SIZE": "4"}
    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        embedder = GeminiEmbedder(
            http, "stub-key", BASE_URL, load_settings(env).embedding_batch_size
        )
        vectors = list(embedder.embed(["identical"] * 9))

    assert sizes == [4, 4, 1]
    assert len(vectors) == 9


@pytest.mark.parametrize("value", ["0", "-1", "1.5", ""])
def test_invalid_batch_size(value: str) -> None:
    with pytest.raises(ConfigurationError, match="EMBEDDING_BATCH_SIZE"):
        load_settings({"EMBEDDING_BATCH_SIZE": value})


def test_empty_batch_makes_no_http_call() -> None:
    def respond(_request: httpx.Request) -> httpx.Response:
        raise AssertionError("no request expected")

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        embedder = GeminiEmbedder(http, "stub-key", BASE_URL)
        assert embedder.embed_batch([]) == ()
        assert list(embedder.embed(iter(()))) == []


def test_returned_vectors_are_l2_normalized() -> None:
    contract = EmbeddingContract(dimensions=4)
    response = gemini_response([[3.0, 4.0, 0.0, 0.0]])

    _, result = capture(["חלב"], contract=contract, response=response)

    assert result[0].values == pytest.approx((0.6, 0.8, 0.0, 0.0))
    assert hypot(*result[0].values) == pytest.approx(1.0)


def test_float32_maximum_and_subnormal_values_are_accepted() -> None:
    contract = EmbeddingContract(dimensions=2)
    response = gemini_response([[float.fromhex("0x1.fffffep127"), 1e-45]])

    _, result = capture(["חלב"], contract=contract, response=response)

    assert result[0].values == pytest.approx((1.0, 0.0))


@pytest.mark.parametrize(
    "values",
    [
        [1.0] * 767,  # too narrow
        [1.0] * 769,  # too wide
        [0.0] * 768,  # zero vector
        [True] * 768,  # booleans are not numbers
        [float("nan")] * 768,
        [float("inf")] * 768,
        [float("-inf")] * 768,
        [3.5e38] * 768,  # exceeds finite float32 range
        [-3.5e38] * 768,
    ],
)
def test_rejects_invalid_vectors(values: Sequence[float | bool]) -> None:
    body = json.dumps({"embeddings": [{"values": values}]}, allow_nan=True).encode()
    response = httpx.Response(200, content=body)
    with httpx.Client(transport=httpx.MockTransport(lambda _: response)) as http:
        with pytest.raises(RemoteError, match="^GEMINI_VECTOR_INVALID$"):
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])


@pytest.mark.parametrize(
    "payload",
    [
        {},
        {"embeddings": {}},
        {"embeddings": []},
        {"embeddings": [{"values": [1.0] * 768}, {"values": [1.0] * 768}]},
        {"embeddings": ["not-a-dict"]},
        {"embeddings": [{"values": "not-a-list"}]},
    ],
    ids=["missing", "not-a-list", "too-few", "too-many", "entry-not-dict", "values-not-list"],
)
def test_rejects_malformed_response(payload: dict[str, object]) -> None:
    response = httpx.Response(200, json=payload)
    with httpx.Client(transport=httpx.MockTransport(lambda _: response)) as http:
        with pytest.raises(RemoteError, match="^GEMINI_"):
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])


def test_count_mismatch_is_response_invalid() -> None:
    response = httpx.Response(200, json={"embeddings": []})
    with httpx.Client(transport=httpx.MockTransport(lambda _: response)) as http:
        with pytest.raises(RemoteError, match="^GEMINI_RESPONSE_INVALID$"):
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])


def test_api_key_invalid_on_http_400_pauses_and_sanitizes() -> None:
    api_key_fixture = "stub-secret-key-123"
    body = {
        "error": {
            "code": 400,
            "message": f"API key not valid. Please pass a valid API key: {api_key_fixture}",
            "status": "INVALID_ARGUMENT",
            "details": [
                {
                    "@type": "type.googleapis.com/google.rpc.ErrorInfo",
                    "reason": "API_KEY_INVALID",
                    "domain": "googleapis.com",
                }
            ],
        }
    }
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(400, json=body))
    ) as http:
        with pytest.raises(RemoteError, match="^GEMINI_AUTH$") as error:
            GeminiEmbedder(http, api_key_fixture, BASE_URL).embed_batch(["one"])

    assert error.value.kind == "pause"
    assert error.value.http_status == 400
    assert api_key_fixture not in str(error.value)
    assert "API_KEY_INVALID" not in str(error.value)
    assert "API key not valid" not in str(error.value)


def test_plain_bad_request_is_input_error_for_bisect() -> None:
    body = {"error": {"code": 400, "status": "INVALID_ARGUMENT", "message": "bad content"}}
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(400, json=body))
    ) as http:
        with pytest.raises(RemoteError, match="^GEMINI_INPUT$") as error:
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])

    assert error.value.kind == "input"


@pytest.mark.parametrize("status", [401, 403])
def test_auth_failures_pause(status: int) -> None:
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(status, json={"error": {}}))
    ) as http:
        with pytest.raises(RemoteError, match="^GEMINI_AUTH$") as error:
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])

    assert error.value.kind == "pause"


def test_missing_model_pauses() -> None:
    body = {"error": {"code": 404, "status": "NOT_FOUND", "message": "model not found"}}
    with httpx.Client(
        transport=httpx.MockTransport(lambda _: httpx.Response(404, json=body))
    ) as http:
        with pytest.raises(RemoteError, match="^GEMINI_NOT_FOUND$") as error:
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])

    assert error.value.kind == "pause"
    assert error.value.http_status == 404


def test_retry_after_and_error_response_is_sanitized() -> None:
    with httpx.Client(
        transport=httpx.MockTransport(
            lambda _: httpx.Response(
                429, headers={"Retry-After": "27"}, text="private upstream body"
            )
        )
    ) as http:
        with pytest.raises(RemoteError, match="^GEMINI_UNAVAILABLE$") as error:
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])

    assert error.value.retry_after == 27
    assert error.value.http_status == 429
    assert error.value.kind == "retry"
    assert "private" not in str(error.value)


def test_transport_error_is_sanitized() -> None:
    def respond(_request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("connection refused to secret-host.internal")

    with httpx.Client(transport=httpx.MockTransport(respond)) as http:
        with pytest.raises(RemoteError, match="^GEMINI_UNAVAILABLE$") as error:
            GeminiEmbedder(http, "stub-key", BASE_URL).embed_batch(["one"])

    assert error.value.transport_error == "ConnectError"
    assert "secret-host" not in str(error.value)
