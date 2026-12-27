from collections.abc import Mapping
from datetime import UTC, datetime
from email.utils import parsedate_to_datetime
from math import isfinite
from typing import TypeGuard

import httpx


class RemoteError(Exception):
    def __init__(
        self,
        code: str,
        *,
        kind: str = "retry",
        retry_after: float = 0,
        http_status: int | None = None,
        transport_error: str | None = None,
    ) -> None:
        super().__init__(code)
        self.kind = kind
        self.retry_after = retry_after
        self.http_status = http_status
        self.transport_error = transport_error


def _is_dict(value: object) -> TypeGuard[dict[object, object]]:
    return isinstance(value, dict)


def _is_str_dict(value: object) -> TypeGuard[dict[str, object]]:
    return _is_dict(value) and all(isinstance(key, str) for key in value)


def retry_after_seconds(value: str) -> float:
    try:
        if value.isascii() and value.isdecimal():
            seconds = float(value)
            return seconds if isfinite(seconds) else 0
        when = parsedate_to_datetime(value)
        if when.tzinfo is None:
            when = when.replace(tzinfo=UTC)
        return max(0, (when - datetime.now(UTC)).total_seconds())
    except (TypeError, ValueError, OverflowError):
        return 0


def _body_excerpt(response: httpx.Response) -> str:
    try:
        return response.content[:8192].decode("utf-8", errors="ignore")
    except (httpx.HTTPError, OSError, RuntimeError, ValueError, TypeError):
        return ""


def _has_api_key_invalid(response: httpx.Response) -> bool:
    return "API_KEY_INVALID" in _body_excerpt(response)


def _post(
    client: httpx.Client,
    url: str,
    headers: dict[str, str],
    payload: Mapping[str, object],
    service: str,
) -> dict[str, object]:
    try:
        response = client.post(url, headers=headers, json=payload)
    except httpx.HTTPError as error:
        raise RemoteError(f"{service}_UNAVAILABLE", transport_error=type(error).__name__) from None

    status = response.status_code
    if status >= 500 or status in (408, 425, 429):
        delay = retry_after_seconds(response.headers.get("Retry-After", ""))
        raise RemoteError(f"{service}_UNAVAILABLE", retry_after=delay, http_status=status)
    if status in (401, 403) or (status == 400 and _has_api_key_invalid(response)):
        raise RemoteError(f"{service}_AUTH", kind="pause", http_status=status)
    if status == 404:
        raise RemoteError(f"{service}_NOT_FOUND", kind="pause", http_status=status)
    if status in (400, 413, 422):
        raise RemoteError(f"{service}_INPUT", kind="input", http_status=status)
    if not response.is_success:
        raise RemoteError(f"{service}_HTTP_STATUS", kind="pause", http_status=status)

    try:
        data: object = response.json()
    except (ValueError, RecursionError):
        raise RemoteError(f"{service}_RESPONSE_INVALID") from None
    if not _is_str_dict(data):
        raise RemoteError(f"{service}_RESPONSE_INVALID")
    return data


def post_json(
    client: httpx.Client,
    url: str,
    token: str,
    payload: Mapping[str, object],
    service: str,
) -> dict[str, object]:
    return _post(client, url, {"Authorization": f"Bearer {token}"}, payload, service)


def post_json_api_key(
    client: httpx.Client,
    url: str,
    api_key: str,
    payload: Mapping[str, object],
    service: str,
) -> dict[str, object]:
    return _post(client, url, {"x-goog-api-key": api_key}, payload, service)
