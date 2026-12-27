import re
from collections.abc import Sequence
from typing import TypeGuard

import httpx

from .client import Vectors
from .remote import RemoteError, post_json
from .text import CONTRACT

_VECTOR_FIELD = "vector"
_SCHEMA_ERROR = "ZILLIZ_SCHEMA_MISMATCH"


def _schema_error() -> RemoteError:
    return RemoteError(_SCHEMA_ERROR, kind="pause")


def _is_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _is_str_dict(value: object) -> TypeGuard[dict[str, object]]:
    return _is_dict(value) and all(isinstance(key, str) for key in value)


def _is_object_list(value: object) -> TypeGuard[list[object]]:
    return isinstance(value, list)


def _objects(value: object) -> list[dict[str, object]]:
    if not _is_object_list(value):
        raise _schema_error()
    result: list[dict[str, object]] = []
    for item in value:
        if not _is_str_dict(item):
            raise _schema_error()
        result.append(item)
    return result


def _require_country(country_code: str) -> str:
    if not re.fullmatch(r"[A-Z]{2}", country_code):
        raise RemoteError("ZILLIZ_COUNTRY_INVALID", kind="pause")
    return country_code


def _vector_values(vector: Vectors | Sequence[float]) -> list[float]:
    values = vector.values if isinstance(vector, Vectors) else vector
    return [float(value) for value in values]


class ZillizVectorStore:
    def __init__(
        self,
        client: httpx.Client,
        uri: str,
        token: str,
        collection: str,
        dimensions: int = CONTRACT.dimensions,
    ) -> None:
        self._client = client
        self._uri = uri
        self._token = token
        self._collection = collection
        self._dimensions = dimensions
        self._validated = False

    def _request(self, path: str, **params: object) -> object:
        try:
            response = post_json(
                self._client,
                f"{self._uri}/v2/vectordb/{path}",
                self._token,
                {"collectionName": self._collection, **params},
                "ZILLIZ",
            )
        except RemoteError as error:
            if error.kind == "input":
                raise _schema_error() from None
            raise
        code = response.get("code")
        if type(code) is not int:
            raise RemoteError("ZILLIZ_RESPONSE_INVALID")
        if code in (100, 109, 700, 1100):
            raise _schema_error()
        if code in (401, 403, 1800, 1801, 1802):
            raise RemoteError("ZILLIZ_AUTH", kind="pause")
        if code != 0:
            raise RemoteError("ZILLIZ_WRITE_OR_READ_FAILED")
        return response.get("data")

    def validate_schema(self) -> None:
        self._validated = False
        schema = self._request("collections/describe")
        if not _is_str_dict(schema) or schema.get("autoId") is not False:
            raise _schema_error()
        fields = _objects(schema.get("fields"))
        indexes = _objects(schema.get("indexes"))
        primary = [field for field in fields if field.get("primaryKey") is True]
        if len(primary) != 1 or (
            primary[0].get("name"),
            primary[0].get("type"),
            primary[0].get("autoId"),
        ) != ("primary_key", "Int64", False):
            raise _schema_error()

        countries = [field for field in fields if field.get("name") == "country_code"]
        if len(countries) != 1 or countries[0].get("type") != "VarChar":
            raise _schema_error()
        params = countries[0].get("params")
        if _is_str_dict(params):
            lengths: list[object] = [params.get("max_length")]
        else:
            lengths = [p.get("value") for p in _objects(params) if p.get("key") == "max_length"]
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,5}", str(lengths[0])):
            raise _schema_error()
        raw_length = lengths[0]
        if not isinstance(raw_length, (int, str)) or int(raw_length) < 2:
            raise _schema_error()

        vectors = [field for field in fields if field.get("type") == "FloatVector"]
        if len(vectors) != 1 or vectors[0].get("name") != _VECTOR_FIELD:
            raise _schema_error()
        vector_params = _objects(vectors[0].get("params"))
        if [str(param.get("value")) for param in vector_params if param.get("key") == "dim"] != [
            str(self._dimensions)
        ]:
            raise _schema_error()

        vector_indexes = [index for index in indexes if index.get("fieldName") == _VECTOR_FIELD]
        if len(vector_indexes) != 1:
            raise _schema_error()
        index_name = vector_indexes[0].get("indexName")
        if not isinstance(index_name, str) or not index_name:
            raise _schema_error()
        details = _objects(self._request("indexes/describe", indexName=index_name))
        if len(details) != 1 or (
            details[0].get("fieldName"),
            details[0].get("indexType"),
            details[0].get("metricType"),
        ) != (_VECTOR_FIELD, "AUTOINDEX", "COSINE"):
            raise _schema_error()
        self._validated = True

    def _confirmed_upsert(self, rows: list[dict[str, object]], *, partial: bool = False) -> None:
        data = self._request(
            "entities/upsert",
            data=rows,
            **({"partialUpdate": True} if partial else {}),
        )
        expected_ids = {str(row["primary_key"]) for row in rows}
        if not _is_str_dict(data):
            raise RemoteError("ZILLIZ_UPSERT_UNCONFIRMED")
        upsert_count = data.get("upsertCount")
        upsert_ids = data.get("upsertIds")
        if (
            type(upsert_count) is not int
            or upsert_count != len(rows)
            or not _is_object_list(upsert_ids)
            or {str(value) for value in upsert_ids} != expected_ids
        ):
            raise RemoteError("ZILLIZ_UPSERT_UNCONFIRMED")

    def upsert_batch(self, entries: Sequence[tuple[int, str, Vectors | Sequence[float]]]) -> None:
        if not self._validated:
            raise _schema_error()
        rows: list[dict[str, object]] = [
            {
                "primary_key": document_id,
                "country_code": _require_country(country_code),
                _VECTOR_FIELD: _vector_values(vector),
            }
            for document_id, country_code, vector in entries
        ]
        if rows:
            self._confirmed_upsert(rows)

    def upsert(self, document_id: int, vectors: Vectors, *, country_code: str) -> None:
        self.upsert_batch([(document_id, country_code, vectors)])

    def _get(self, ids: Sequence[int], *fields: str) -> dict[int, dict[str, object]]:
        wanted = {str(document_id): document_id for document_id in ids}
        rows = _objects(
            self._request(
                "entities/get",
                id=list(ids),
                outputFields=["primary_key", *fields],
                consistencyLevel="Strong",
            )
        )
        result: dict[int, dict[str, object]] = {}
        for row in rows:
            key = wanted.get(str(row.get("primary_key")))
            if key is None or key in result or any(field not in row for field in fields):
                raise RemoteError("ZILLIZ_RESPONSE_INVALID")
            result[key] = row | {"primary_key": key}
        return result

    def countries(self, ids: Sequence[int]) -> dict[int, str | None]:
        result: dict[int, str | None] = {}
        for key, row in self._get(ids, "country_code").items():
            country = row["country_code"]
            if country is not None and not isinstance(country, str):
                raise RemoteError("ZILLIZ_RESPONSE_INVALID")
            result[key] = country
        return result

    def retag_source(self, document_id: int) -> dict[str, object]:
        if not self._validated:
            raise _schema_error()
        before = self._get([document_id], "country_code", _VECTOR_FIELD).get(document_id)
        if before is None:
            raise RemoteError("ZILLIZ_RETAG_SOURCE_INVALID")
        vector = before[_VECTOR_FIELD]
        if not _is_object_list(vector) or len(vector) != self._dimensions:
            raise RemoteError("ZILLIZ_RETAG_SOURCE_INVALID")
        return before

    def retag(self, document_id: int, country_code: str, before: dict[str, object]) -> None:
        if not self._validated:
            raise _schema_error()
        self._confirmed_upsert(
            [{"primary_key": document_id, "country_code": _require_country(country_code)}],
            partial=True,
        )
        after = self._get([document_id], "country_code", _VECTOR_FIELD).get(document_id)
        if after != (before | {"country_code": country_code}):
            raise RemoteError("ZILLIZ_RETAG_UNCONFIRMED")

    def delete(self, document_id: int) -> None:
        if not self._validated:
            raise _schema_error()
        result = self._request("entities/delete", id=str(document_id))
        if not _is_str_dict(result):
            raise RemoteError("ZILLIZ_DELETE_UNCONFIRMED")
        delete_count = result.get("deleteCount")
        if type(delete_count) is not int or delete_count not in (0, 1):
            raise RemoteError("ZILLIZ_DELETE_UNCONFIRMED")
        remaining = self._request(
            "entities/get",
            id=[document_id],
            outputFields=["primary_key"],
            consistencyLevel="Strong",
        )
        if remaining != []:
            raise RemoteError("ZILLIZ_DELETE_UNCONFIRMED")

    def row_count(self, country_code: str | None = None) -> int:
        expression = (
            "" if country_code is None else f'country_code == "{_require_country(country_code)}"'
        )
        data = _objects(
            self._request(
                "entities/query",
                filter=expression,
                outputFields=["count(*)"],
                consistencyLevel="Strong",
            )
        )
        if len(data) != 1:
            raise RemoteError("ZILLIZ_RESPONSE_INVALID")
        count = data[0].get("count(*)")
        if type(count) is not int:
            raise RemoteError("ZILLIZ_RESPONSE_INVALID")
        return count

    def verify_documents(self, ids: tuple[int, int]) -> bool:
        data = _objects(
            self._request(
                "entities/get",
                id=list(ids),
                outputFields=["primary_key", _VECTOR_FIELD],
                consistencyLevel="Strong",
            )
        )
        if len(data) != 2 or {str(row.get("primary_key")) for row in data} != {
            str(doc_id) for doc_id in ids
        }:
            return False
        for row in data:
            vector = row.get(_VECTOR_FIELD)
            if not _is_object_list(vector) or len(vector) != self._dimensions:
                return False
        return True
