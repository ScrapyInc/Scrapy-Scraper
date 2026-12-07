import json

import httpx
import pytest

from ingestor.config import (
    ConfigurationError,
    load_embedding_service_settings,
    load_vector_store_settings,
)
from ingestor.embeddings.client import Vectors
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.vector_store import ZillizVectorStore

ENV = {
    "NVIDIA_NIM_KEY": "fake-nvidia-secret",
    "ZILLIZ_URI": "https://test.example:19530/",
    "ZILLIZ_TOKEN": "fake-zilliz-secret",
    "ZILLIZ_COLLECTION": "products",
}


class CollectionStub:
    def __init__(self):
        self.requests = []
        self.rows = {}
        self.auto_id = False
        self.metric = "COSINE"
        self.short_dim = "768"
        self.country_fields = [
            {
                "name": "country_code",
                "type": "VarChar",
                "params": [{"key": "max_length", "value": "2"}],
            }
        ]
        self.write_error = 0
        self.ignore_delete = False

    def __call__(self, request):
        assert request.headers["Authorization"] == "Bearer fake-zilliz-secret"
        payload = json.loads(request.content)
        assert payload.pop("collectionName") == "products"
        route = request.url.path.removeprefix("/v2/vectordb/")
        self.requests.append(route)
        if route == "collections/describe":
            data = {
                "autoId": self.auto_id,
                "fields": [
                    *self.country_fields,
                    {"name": "primary_key", "type": "Int64", "autoId": False, "primaryKey": True},
                    {
                        "name": "vector2048",
                        "type": "FloatVector",
                        "params": [{"key": "dim", "value": "2048"}],
                    },
                    {
                        "name": "vector768",
                        "type": "FloatVector",
                        "params": [{"key": "dim", "value": self.short_dim}],
                    },
                ],
                "indexes": [
                    {"fieldName": name, "indexName": name} for name in ("vector2048", "vector768")
                ],
            }
        elif route == "indexes/describe":
            data = [
                {
                    "fieldName": payload["indexName"],
                    "indexType": "AUTOINDEX",
                    "metricType": self.metric,
                }
            ]
        elif route == "entities/query":
            assert payload == {
                "filter": "",
                "outputFields": ["count(*)"],
                "consistencyLevel": "Strong",
            }
            data = [{"count(*)": len(self.rows)}]
        elif route == "entities/get":
            assert payload["consistencyLevel"] == "Strong"
            data = [
                {field: self.rows[key][field] for field in payload["outputFields"]}
                for key in payload["id"]
                if key in self.rows
            ]
        elif self.write_error:
            return httpx.Response(
                200, json={"code": self.write_error, "message": "private payload"}
            )
        elif route == "entities/delete":
            assert set(payload) == {"id"}
            document_id = int(payload["id"])
            removed = None if self.ignore_delete else self.rows.pop(document_id, None)
            data = {"deleteCount": int(removed is not None)}
        else:
            assert route == "entities/upsert"
            (row,) = payload["data"]
            self.rows[row["primary_key"]] = row
            data = {"upsertCount": 1, "upsertIds": [str(row["primary_key"])]}
        return httpx.Response(200, json={"code": 0, "data": data})


@pytest.fixture
def stub_store():
    stub = CollectionStub()
    config = load_embedding_service_settings(ENV)
    with httpx.Client(transport=httpx.MockTransport(stub)) as client:
        yield (
            stub,
            ZillizVectorStore(
                client, config.zilliz_uri, config.zilliz_token, config.zilliz_collection
            ),
        )


def test_upsert_has_both_vectors_and_reuses_the_document_id(stub_store):
    stub, store = stub_store
    vectors = Vectors((1.0,) * 2048, (0.5,) * 768)
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH"):
        store.upsert(1, vectors, country_code="IL")
    store.validate_schema()
    for document_id in (2**52, 2**52, 2**52 + 1):
        store.upsert(document_id, vectors, country_code="ES")
    assert len(stub.rows) == 2
    assert stub.requests[:3] == ["collections/describe", "indexes/describe", "indexes/describe"]
    for document_id, row in stub.rows.items():
        assert row == {
            "primary_key": document_id,
            "country_code": "ES",
            "vector2048": list(vectors.full),
            "vector768": list(vectors.short),
        }


def test_pilot_verifies_count_and_both_dimensions_with_strong_reads(stub_store):
    _, store = stub_store
    store.validate_schema()
    assert store.row_count() == 0
    ids = (2**52, 2**52 + 1)
    for document_id in ids:
        store.upsert(document_id, Vectors((1.0,) * 2048, (0.5,) * 768), country_code="IL")
    assert store.row_count() == 2
    assert store.verify_documents(ids)
    assert not store.verify_documents((ids[0], ids[1] + 1))


def test_delete_confirms_only_the_target_id_is_absent(stub_store):
    stub, store = stub_store
    retired, current = 2**52, 2**52 + 1
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH"):
        store.delete(retired)
    store.validate_schema()
    for document_id in (retired, current):
        store.upsert(document_id, Vectors((1.0,) * 2048, (0.5,) * 768), country_code="IL")
    stub.ignore_delete = True
    with pytest.raises(RemoteError, match="ZILLIZ_DELETE_UNCONFIRMED"):
        store.delete(retired)
    stub.ignore_delete = False
    store.delete(retired)
    store.delete(retired)
    assert set(stub.rows) == {current}


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("auto_id", True),
        ("short_dim", "2048"),
        ("metric", "L2"),
        ("country_fields", []),
        ("country_fields", [{"name": "country_code", "type": "Int64"}]),
        (
            "country_fields",
            [
                {
                    "name": "country_code",
                    "type": "VarChar",
                    "params": [{"key": "max_length", "value": "1"}],
                }
            ],
        ),
    ],
)
def test_schema_mismatch_prevents_writes(stub_store, field, value):
    stub, store = stub_store
    setattr(stub, field, value)
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH") as error:
        store.validate_schema()
    assert error.value.kind == "pause"
    assert "entities/upsert" not in stub.requests


@pytest.mark.parametrize("country_code", ["il", "ESP", "\u00c9S"])
def test_upsert_rejects_noncanonical_country_before_http(stub_store, country_code):
    stub, store = stub_store
    store.validate_schema()
    vectors = Vectors((1.0,) * 2048, (0.5,) * 768)
    with pytest.raises(RemoteError, match="ZILLIZ_COUNTRY_INVALID"):
        store.upsert(1, vectors, country_code=country_code)
    assert "entities/upsert" not in stub.requests


@pytest.mark.parametrize(
    ("status", "kind", "code"),
    [
        (109, "pause", "ZILLIZ_SCHEMA_MISMATCH"),
        (1800, "pause", "ZILLIZ_AUTH"),
        (1, "retry", "ZILLIZ_WRITE_OR_READ_FAILED"),
    ],
)
def test_zilliz_application_errors_are_sanitized(stub_store, status, kind, code):
    stub, store = stub_store
    store.validate_schema()
    stub.write_error = status
    with pytest.raises(RemoteError, match=f"^{code}$") as error:
        store.upsert(1, Vectors((1.0,) * 2048, (1.0,) * 768), country_code="IL")
    assert error.value.kind == kind


@pytest.mark.parametrize("name", ENV)
def test_worker_configuration_requires_all_credentials_and_collection(name):
    settings = ENV | {name: ""}
    with pytest.raises(ConfigurationError, match=f"^{name} is required$"):
        load_embedding_service_settings(settings)


def test_zilliz_config_redacts_endpoint_and_credentials():
    config = load_embedding_service_settings(ENV)
    assert config.nvidia_api_key == ENV["NVIDIA_NIM_KEY"]
    assert "fake-" not in repr(config)
    assert "test.example" not in repr(config)
    assert config.zilliz_uri == "https://test.example:19530"
    with pytest.raises(ConfigurationError, match="^ZILLIZ_URI must be an HTTPS cluster endpoint$"):
        load_embedding_service_settings(ENV | {"ZILLIZ_URI": "https://user:password@test.example"})


def test_country_operations_can_load_only_zilliz_credentials():
    config = load_vector_store_settings(
        {name: value for name, value in ENV.items() if name.startswith("ZILLIZ_")}
    )
    assert config.zilliz_collection == "products"
    assert "fake-" not in repr(config)
