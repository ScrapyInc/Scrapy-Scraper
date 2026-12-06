"""Validate and write to the existing Zilliz Cloud collection via REST v2."""

import httpx

from .client import Vectors
from .remote import RemoteError, post_json
from .text import CONTRACT

_FIELDS = {"vector2048": CONTRACT.dimensions, "vector768": CONTRACT.short_dimensions}
_SCHEMA_ERROR = "ZILLIZ_SCHEMA_MISMATCH"


def _schema_error() -> RemoteError:
    return RemoteError(_SCHEMA_ERROR, kind="pause")


def _objects(value: object) -> list[dict]:
    if not isinstance(value, list) or any(not isinstance(item, dict) for item in value):
        raise _schema_error()
    return value


class ZillizVectorStore:
    def __init__(self, client: httpx.Client, uri: str, token: str, collection: str):
        self._client = client
        self._uri = uri
        self._token = token
        self._collection = collection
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

        for name, dimensions in _FIELDS.items():
            matches = [field for field in fields if field.get("name") == name]
            if len(matches) != 1 or matches[0].get("type") != "FloatVector":
                raise _schema_error()
            params = _objects(matches[0].get("params"))
            if [str(param.get("value")) for param in params if param.get("key") == "dim"] != [
                str(dimensions)
            ]:
                raise _schema_error()

            field_indexes = [index for index in indexes if index.get("fieldName") == name]
            if len(field_indexes) != 1:
                raise _schema_error()
            index_name = field_indexes[0].get("indexName")
            if not isinstance(index_name, str) or not index_name:
                raise _schema_error()
            details = _objects(self._request("indexes/describe", indexName=index_name))
            if len(details) != 1 or (
                details[0].get("fieldName"),
                details[0].get("indexType"),
                details[0].get("metricType"),
            ) != (name, "AUTOINDEX", "COSINE"):
                raise _schema_error()
        self._validated = True

    def upsert(self, document_id: int, vectors: Vectors) -> None:
        if not self._validated:
            raise _schema_error()
        data = self._request(
            "entities/upsert",
            data=[
                {"primary_key": document_id, "vector2048": vectors.full, "vector768": vectors.short}
            ],
        )
        if (
            not isinstance(data, dict)
            or type(data.get("upsertCount")) is not int
            or data["upsertCount"] != 1
            or data.get("upsertIds") not in ([document_id], [str(document_id)])
        ):
            raise RemoteError("ZILLIZ_UPSERT_UNCONFIRMED")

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

    def row_count(self) -> int:
        data = _objects(
            self._request(
                "entities/query", filter="", outputFields=["count(*)"], consistencyLevel="Strong"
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
                outputFields=["primary_key", *_FIELDS],
                consistencyLevel="Strong",
            )
        )
        return (
            len(data) == 2
            and {str(row.get("primary_key")) for row in data} == {str(doc_id) for doc_id in ids}
            and all(
                isinstance(row.get(field), list) and len(row[field]) == dimensions
                for row in data
                for field, dimensions in _FIELDS.items()
            )
        )
