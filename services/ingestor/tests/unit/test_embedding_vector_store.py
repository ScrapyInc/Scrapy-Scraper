from collections.abc import Iterator, Sequence

import httpx
import pytest

from ingestor.config import (
    ConfigurationError,
    load_embedding_service_settings,
    load_vector_store_settings,
)
from ingestor.embeddings.client import Vectors
from ingestor.embeddings.remote import RemoteError
from ingestor.embeddings.text import CONTRACT
from ingestor.embeddings.vector_store import ZillizVectorStore
from tests.helpers import as_dict, as_list, int_field, json_dict

ENV = {
    "EMBEDDING_API_KEY": "fake-embedding-secret",
    "ZILLIZ_URI": "https://test.example:19530/",
    "ZILLIZ_TOKEN": "fake-zilliz-secret",
    "ZILLIZ_COLLECTION": "products",
}


def make_vector(seed: float = 0.5) -> Vectors:
    return Vectors((seed,) * CONTRACT.dimensions)


class CollectionStub:
    def __init__(self) -> None:
        self.requests: list[str] = []
        self.upserts: list[list[dict[str, object]]] = []
        self.rows: dict[int, dict[str, object]] = {}
        self.auto_id = False
        self.metric = "COSINE"
        self.index_type = "AUTOINDEX"
        self.index_field = "vector"
        self.dim = str(CONTRACT.dimensions)
        self.vector_name = "vector"
        self.vector_type = "FloatVector"
        self.extra_vector: dict[str, object] | None = None
        self.country_fields: list[dict[str, object]] = [
            {
                "name": "country_code",
                "type": "VarChar",
                "params": [{"key": "max_length", "value": "2"}],
            }
        ]
        self.upsert_count: int | None = None
        self.upsert_ids: Sequence[str | int] | None = None
        self.omit_upsert_ids = False
        self.write_error = 0
        self.ignore_delete = False

    def __call__(self, request: httpx.Request) -> httpx.Response:
        assert request.headers["Authorization"] == "Bearer fake-zilliz-secret"
        payload = json_dict(request.content.decode("utf-8"))
        assert payload.pop("collectionName") == "products"
        route = request.url.path.removeprefix("/v2/vectordb/")
        self.requests.append(route)
        data: object
        if route == "collections/describe":
            fields: list[dict[str, object]] = [
                *self.country_fields,
                {"name": "primary_key", "type": "Int64", "autoId": False, "primaryKey": True},
                {
                    "name": self.vector_name,
                    "type": self.vector_type,
                    "params": [{"key": "dim", "value": self.dim}],
                },
            ]
            if self.extra_vector is not None:
                fields.append(self.extra_vector)
            data = {
                "autoId": self.auto_id,
                "fields": fields,
                "indexes": [{"fieldName": self.index_field, "indexName": "vector"}],
            }
        elif route == "indexes/describe":
            assert payload["indexName"] == "vector"
            data = [
                {
                    "fieldName": self.index_field,
                    "indexType": self.index_type,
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
            output_fields = [str(f) for f in as_list(payload["outputFields"])]
            get_rows: list[dict[str, object]] = []
            for key_obj in as_list(payload["id"]):
                assert isinstance(key_obj, int)
                if key_obj in self.rows:
                    get_rows.append({field: self.rows[key_obj][field] for field in output_fields})
            data = get_rows
        elif self.write_error:
            return httpx.Response(
                200, json={"code": self.write_error, "message": "private payload"}
            )
        elif route == "entities/delete":
            assert set(payload) == {"id"}
            raw_id = payload["id"]
            assert isinstance(raw_id, (int, str))
            document_id = int(raw_id)
            removed = None if self.ignore_delete else self.rows.pop(document_id, None)
            data = {"deleteCount": int(removed is not None)}
        else:
            assert route == "entities/upsert"
            raw_rows = as_list(payload["data"])
            assert raw_rows
            rows = [as_dict(entry) for entry in raw_rows]
            partial = bool(payload.get("partialUpdate", False))
            assert set(payload) <= {"data", "partialUpdate"}
            for row in rows:
                pk = int_field(row, "primary_key")
                if partial:
                    self.rows[pk].update(row)
                else:
                    self.rows[pk] = dict(row)
            self.upserts.append(rows)
            ids: Sequence[str | int] = (
                self.upsert_ids
                if self.upsert_ids is not None
                else [str(row["primary_key"]) for row in reversed(rows)]
            )
            upsert_data: dict[str, object] = {
                "upsertCount": len(rows) if self.upsert_count is None else self.upsert_count,
                "upsertIds": list(ids),
            }
            if self.omit_upsert_ids:
                upsert_data.pop("upsertIds")
            data = upsert_data
        return httpx.Response(200, json={"code": 0, "data": data})


type _StubStore = tuple[CollectionStub, ZillizVectorStore]


@pytest.fixture
def stub_store() -> Iterator[_StubStore]:
    stub = CollectionStub()
    config = load_embedding_service_settings(ENV)
    with httpx.Client(transport=httpx.MockTransport(stub)) as client:
        yield (
            stub,
            ZillizVectorStore(
                client, config.zilliz_uri, config.zilliz_token, config.zilliz_collection
            ),
        )


def test_upsert_batch_writes_one_vector_column_in_one_request(stub_store: _StubStore) -> None:
    stub, store = stub_store
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH"):
        store.upsert_batch([(1, "IL", make_vector())])
    store.validate_schema()
    stub.upsert_ids = [str(2**52 + 1), str(2**52)]
    entries = [
        (2**52, "IL", make_vector(0.6)),
        (2**52 + 1, "ES", make_vector(0.8)),
    ]
    store.upsert_batch(entries)
    assert stub.requests == ["collections/describe", "indexes/describe", "entities/upsert"]
    assert len(stub.upserts) == 1
    assert len(stub.upserts[0]) == 2
    assert len(stub.rows) == 2
    for document_id, country_code, vectors in entries:
        assert stub.rows[document_id] == {
            "primary_key": document_id,
            "country_code": country_code,
            "vector": list(vectors.values),
        }


@pytest.mark.parametrize(
    "upsert_ids",
    [
        [str(2**52 + 2), str(2**52), str(2**52 + 1)],
        [2**52 + 2, 2**52, 2**52 + 1],
    ],
)
def test_upsert_batch_accepts_out_of_order_returned_ids(
    stub_store: _StubStore, upsert_ids: Sequence[str | int]
) -> None:
    stub, store = stub_store
    store.validate_schema()
    stub.upsert_ids = upsert_ids
    store.upsert_batch([(doc_id, "IL", make_vector()) for doc_id in (2**52, 2**52 + 1, 2**52 + 2)])
    assert len(stub.upserts) == 1
    assert set(stub.rows) == {2**52, 2**52 + 1, 2**52 + 2}


def test_upsert_batch_rejects_unconfirmed_count(stub_store: _StubStore) -> None:
    stub, store = stub_store
    store.validate_schema()
    stub.upsert_count = 1
    with pytest.raises(RemoteError, match="ZILLIZ_UPSERT_UNCONFIRMED"):
        store.upsert_batch([(1, "IL", make_vector()), (2, "IL", make_vector())])


@pytest.mark.parametrize("upsert_ids", [["1", "3"], ["1"], ["1", "2", "3"], []])
def test_upsert_batch_rejects_mismatched_returned_ids(
    stub_store: _StubStore, upsert_ids: Sequence[str]
) -> None:
    stub, store = stub_store
    store.validate_schema()
    stub.upsert_ids = upsert_ids
    with pytest.raises(RemoteError, match="ZILLIZ_UPSERT_UNCONFIRMED"):
        store.upsert_batch([(1, "IL", make_vector()), (2, "IL", make_vector())])


def test_upsert_batch_rejects_a_missing_returned_id_list(stub_store: _StubStore) -> None:
    stub, store = stub_store
    store.validate_schema()
    stub.omit_upsert_ids = True
    with pytest.raises(RemoteError, match="ZILLIZ_UPSERT_UNCONFIRMED"):
        store.upsert_batch([(1, "IL", make_vector()), (2, "IL", make_vector())])


def test_single_upsert_writes_one_entity(stub_store: _StubStore) -> None:
    stub, store = stub_store
    store.validate_schema()
    vectors = make_vector(0.25)
    store.upsert(2**52, vectors, country_code="ES")
    assert stub.rows == {
        2**52: {
            "primary_key": 2**52,
            "country_code": "ES",
            "vector": list(vectors.values),
        }
    }
    assert stub.requests[-1] == "entities/upsert"


def test_pilot_verifies_count_and_single_vector_dimension_with_strong_reads(
    stub_store: _StubStore,
) -> None:
    stub, store = stub_store
    store.validate_schema()
    assert store.row_count() == 0
    ids = (2**52, 2**52 + 1)
    store.upsert_batch([(doc_id, "IL", make_vector()) for doc_id in ids])
    assert store.row_count() == 2
    assert store.verify_documents(ids)
    assert not store.verify_documents((ids[0], ids[1] + 1))
    stub.rows[ids[0]]["vector"] = [0.5] * (CONTRACT.dimensions - 1)
    assert not store.verify_documents(ids)


def test_delete_confirms_only_the_target_id_is_absent(stub_store: _StubStore) -> None:
    stub, store = stub_store
    retired, current = 2**52, 2**52 + 1
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH"):
        store.delete(retired)
    store.validate_schema()
    store.upsert_batch([(retired, "IL", make_vector()), (current, "IL", make_vector())])
    stub.ignore_delete = True
    with pytest.raises(RemoteError, match="ZILLIZ_DELETE_UNCONFIRMED"):
        store.delete(retired)
    stub.ignore_delete = False
    store.delete(retired)
    store.delete(retired)
    assert set(stub.rows) == {current}


def test_retag_source_and_retag_preserve_the_single_vector(stub_store: _StubStore) -> None:
    stub, store = stub_store
    store.validate_schema()
    vectors = make_vector(0.25)
    store.upsert_batch([(7, "IL", vectors)])
    before = store.retag_source(7)
    assert before == {
        "primary_key": 7,
        "country_code": "IL",
        "vector": list(vectors.values),
    }
    store.retag(7, "ES", before)
    assert stub.rows[7] == {
        "primary_key": 7,
        "country_code": "ES",
        "vector": list(vectors.values),
    }
    assert stub.upserts[-1] == [{"primary_key": 7, "country_code": "ES"}]


def test_retag_source_rejects_missing_or_wrong_width_vector(stub_store: _StubStore) -> None:
    stub, store = stub_store
    store.validate_schema()
    with pytest.raises(RemoteError, match="ZILLIZ_RETAG_SOURCE_INVALID"):
        store.retag_source(7)
    stub.rows[7] = {
        "primary_key": 7,
        "country_code": "IL",
        "vector": [0.5] * (CONTRACT.dimensions - 1),
    }
    with pytest.raises(RemoteError, match="ZILLIZ_RETAG_SOURCE_INVALID"):
        store.retag_source(7)


def test_retag_rejects_a_changed_vector(stub_store: _StubStore) -> None:
    stub, store = stub_store
    store.validate_schema()
    store.upsert_batch([(7, "IL", make_vector(0.25))])
    before = store.retag_source(7)
    stub.rows[7]["vector"] = [1.0] * CONTRACT.dimensions
    with pytest.raises(RemoteError, match="ZILLIZ_RETAG_UNCONFIRMED"):
        store.retag(7, "ES", before)


_SCHEMA_MISMATCH_CASES: list[tuple[str, object]] = [
    ("auto_id", True),
    ("dim", "512"),
    ("metric", "L2"),
    ("index_type", "IVF_FLAT"),
    ("index_field", "vector2048"),
    ("vector_name", "vector768"),
    ("vector_type", "BinaryVector"),
    (
        "extra_vector",
        {
            "name": "vector2048",
            "type": "FloatVector",
            "params": [{"key": "dim", "value": "2048"}],
        },
    ),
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
    (
        "country_fields",
        [{"name": "country_code", "type": "VarChar", "params": []}],
    ),
]


@pytest.mark.parametrize(("field", "value"), _SCHEMA_MISMATCH_CASES)
def test_schema_mismatch_prevents_writes(stub_store: _StubStore, field: str, value: object) -> None:
    stub, store = stub_store
    setattr(stub, field, value)
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH") as error:
        store.validate_schema()
    assert error.value.kind == "pause"
    with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH"):
        store.upsert_batch([(1, "IL", make_vector())])
    assert "entities/upsert" not in stub.requests


def test_configured_dimensions_must_match_the_vector_field() -> None:
    stub = CollectionStub()
    stub.dim = "512"
    config = load_vector_store_settings(ENV)
    with httpx.Client(transport=httpx.MockTransport(stub)) as client:
        store = ZillizVectorStore(
            client,
            config.zilliz_uri,
            config.zilliz_token,
            config.zilliz_collection,
            dimensions=512,
        )
        store.validate_schema()
        mismatched = ZillizVectorStore(
            client,
            config.zilliz_uri,
            config.zilliz_token,
            config.zilliz_collection,
        )
        with pytest.raises(RemoteError, match="ZILLIZ_SCHEMA_MISMATCH"):
            mismatched.validate_schema()


@pytest.mark.parametrize("country_code", ["il", "ESP", "\u00c9S"])
def test_upsert_batch_rejects_noncanonical_country_before_http(
    stub_store: _StubStore, country_code: str
) -> None:
    stub, store = stub_store
    store.validate_schema()
    with pytest.raises(RemoteError, match="ZILLIZ_COUNTRY_INVALID"):
        store.upsert_batch([(1, "IL", make_vector()), (2, country_code, make_vector())])
    assert "entities/upsert" not in stub.requests


@pytest.mark.parametrize(
    ("status", "kind", "code"),
    [
        (109, "pause", "ZILLIZ_SCHEMA_MISMATCH"),
        (1800, "pause", "ZILLIZ_AUTH"),
        (1, "retry", "ZILLIZ_WRITE_OR_READ_FAILED"),
    ],
)
def test_zilliz_application_errors_are_sanitized(
    stub_store: _StubStore, status: int, kind: str, code: str
) -> None:
    stub, store = stub_store
    store.validate_schema()
    stub.write_error = status
    with pytest.raises(RemoteError, match=f"^{code}$") as error:
        store.upsert_batch([(1, "IL", make_vector())])
    assert error.value.kind == kind


@pytest.mark.parametrize("name", ENV)
def test_worker_configuration_requires_all_credentials_and_collection(name: str) -> None:
    settings = ENV | {name: ""}
    with pytest.raises(ConfigurationError, match=f"^{name} is required$"):
        load_embedding_service_settings(settings)


def test_zilliz_config_redacts_endpoint_and_credentials() -> None:
    config = load_embedding_service_settings(ENV)
    assert config.embedding_api_key == ENV["EMBEDDING_API_KEY"]
    assert "fake-" not in repr(config)
    assert "test.example" not in repr(config)
    assert config.zilliz_uri == "https://test.example:19530"
    with pytest.raises(ConfigurationError, match="^ZILLIZ_URI must be an HTTPS cluster endpoint$"):
        load_embedding_service_settings(ENV | {"ZILLIZ_URI": "https://user:password@test.example"})


def test_country_operations_can_load_only_zilliz_credentials() -> None:
    config = load_vector_store_settings(
        {name: value for name, value in ENV.items() if name.startswith("ZILLIZ_")}
    )
    assert config.zilliz_collection == "products"
    assert "fake-" not in repr(config)
