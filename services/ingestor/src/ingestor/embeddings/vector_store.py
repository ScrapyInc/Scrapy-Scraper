"""Validate and write to the existing Zilliz Cloud collection via REST v2."""

import re
from collections.abc import Sequence

import httpx

from .client import Vectors
from .remote import RemoteError, post_json
from .text import CONTRACT

_VECTOR_FIELD = "vector"
_SCHEMA_ERROR = "ZILLIZ_SCHEMA_MISMATCH"


def _schema_error() -> RemoteError:
    return RemoteError(_SCHEMA_ERROR, kind="pause")


def _objects(value: object) -> list[dict]:
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise _schema_error()
    return value


def _require_country(country_code: str) -> str:
    if not isinstance(country_code, str) or not re.fullmatch(r"[A-Z]{2}", country_code):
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
    ):
        self._client = client
        self._uri = uri
        self._token = token
        self._collection = collection
        self._dimensions = dimensions
        self._validated = False

    def _request(self, path: str, **params):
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
        if not isinstance(schema, dict) or schema.get("autoId") is not False:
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
        if isinstance(params, dict):
            lengths = [params.get("max_length")]
        else:
            lengths = [p.get("value") for p in _objects(params) if p.get("key") == "max_length"]
        if len(lengths) != 1 or not re.fullmatch(r"[0-9]{1,5}", str(lengths[0])):
            raise _schema_error()
        if int(lengths[0]) < 2:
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

    def _confirmed_upsert(self, rows: list[dict], *, partial: bool = False) -> None:
        data = self._request(
            "entities/upsert",
            data=rows,
            **({"partialUpdate": True} if partial else {}),
        )
        expected_ids = {str(row["primary_key"]) for row in rows}
        if (
            not isinstance(data, dict)
            or type(data.get("upsertCount")) is not int
            or data["upsertCount"] != len(rows)
            or not isinstance(data.get("upsertIds"), list)
            or {str(value) for value in data["upsertIds"]} != expected_ids
        ):
            raise RemoteError("ZILLIZ_UPSERT_UNCONFIRMED")

    def upsert_batch(self, entries: Sequence[tuple[int, str, Vectors | Sequence[float]]]) -> None:
        if not self._validated:
            raise _schema_error()
        rows = [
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

    def _get(self, ids: Sequence[int], *fields: str) -> dict[int, dict]:
        wanted = {str(document_id): document_id for document_id in ids}
        rows = _objects(
            self._request(
                "entities/get",
                id=list(ids),
                outputFields=["primary_key", *fields],
                consistencyLevel="Strong",
            )
        )
        result = {}
        for row in rows:
            key = wanted.get(str(row.get("primary_key")))
            if key is None or key in result or any(field not in row for field in fields):
                raise RemoteError("ZILLIZ_RESPONSE_INVALID")
            result[key] = row | {"primary_key": key}
        return result

    def countries(self, ids: Sequence[int]) -> dict[int, str | None]:
        return {key: row["country_code"] for key, row in self._get(ids, "country_code").items()}

    def retag_source(self, document_id: int) -> dict:
        if not self._validated:
            raise _schema_error()
        before = self._get([document_id], "country_code", _VECTOR_FIELD).get(document_id)
        if (
            before is None
            or not isinstance(before[_VECTOR_FIELD], list)
            or len(before[_VECTOR_FIELD]) != self._dimensions
        ):
            raise RemoteError("ZILLIZ_RETAG_SOURCE_INVALID")
        return before

    def retag(self, document_id: int, country_code: str, before: dict) -> None:
        """Update only the country on an existing entity and verify the stored vector."""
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
        if (
            not isinstance(result, dict)
            or type(result.get("deleteCount")) is not int
            or result["deleteCount"] not in (0, 1)
        ):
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
        if len(data) != 1 or type(data[0].get("count(*)")) is not int:
            raise RemoteError("ZILLIZ_RESPONSE_INVALID")
        return data[0]["count(*)"]

    def verify_documents(self, ids: tuple[int, int]) -> bool:
        data = _objects(
            self._request(
                "entities/get",
                id=list(ids),
                outputFields=["primary_key", _VECTOR_FIELD],
                consistencyLevel="Strong",
            )
        )
        return (
            len(data) == 2
            and {str(row.get("primary_key")) for row in data} == {str(doc_id) for doc_id in ids}
            and all(
                isinstance(row.get(_VECTOR_FIELD), list)
                and len(row[_VECTOR_FIELD]) == self._dimensions
                for row in data
            )
        )
