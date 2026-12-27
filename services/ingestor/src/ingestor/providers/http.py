from collections.abc import Mapping
from time import monotonic
from typing import Self

import httpx

from ..logging.types import Logger
from .stream import SourceError

type RequestScalar = str | int | float | bool | None


class BoundedClient:
    def __init__(
        self,
        *,
        allowed_hosts: frozenset[str],
        timeout_seconds: float,
        max_bytes: int,
        max_requests: int = 40,
        deadline: float | None = None,
        allow_azure: bool = False,
        transport: httpx.BaseTransport | None = None,
        logger: Logger | None = None,
    ) -> None:
        self.allowed_hosts = allowed_hosts
        self.allow_azure = allow_azure
        self.timeout_seconds = timeout_seconds
        self.max_bytes = max_bytes
        self.max_requests = max_requests
        self.deadline = monotonic() + 120 if deadline is None else deadline
        self.request_count = 0
        self._logger = logger
        self._client = httpx.Client(
            timeout=timeout_seconds,
            follow_redirects=False,
            trust_env=False,
            headers={"User-Agent": "neuton-ingestor/0.1", "Accept-Encoding": "identity"},
            transport=transport,
        )

    def __enter__(self) -> Self:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def close(self) -> None:
        self._client.close()

    def get(self, url: str, params: Mapping[str, RequestScalar] | None = None) -> httpx.Response:
        return self._request("GET", url, params=params)

    def post(self, url: str, data: Mapping[str, RequestScalar] | None = None) -> httpx.Response:
        return self._request("POST", url, data=data)

    def _validate_url(self, url: httpx.URL) -> None:
        host = url.host.lower()
        allowed = host in self.allowed_hosts or (
            self.allow_azure and host.endswith(".blob.core.windows.net")
        )
        if not allowed or url.scheme != "https" or url.port not in (None, 443) or url.userinfo:
            raise SourceError("UNAPPROVED_SOURCE_URL")

    def _read_response(self, response: httpx.Response, request_deadline: float) -> httpx.Response:
        if response.status_code >= 400:
            raise SourceError(f"HTTP_{response.status_code}")
        if response.headers.get("content-encoding", "identity").lower() != "identity":
            raise SourceError("HTTP_ENCODING_UNSUPPORTED")
        payload = bytearray()
        chunks = [response.content] if response.is_stream_consumed else response.iter_raw()
        for chunk in chunks:
            if monotonic() >= request_deadline:
                raise SourceError("TIME_LIMIT")
            if len(payload) + len(chunk) > self.max_bytes:
                raise SourceError("SIZE_LIMIT")
            payload.extend(chunk)
        return httpx.Response(
            response.status_code,
            headers=response.headers,
            content=bytes(payload),
            request=response.request,
        )

    def _send_with_redirects(
        self,
        request: httpx.Request,
        request_deadline: float,
        state: list[httpx.Request | int | None],
    ) -> httpx.Response:
        for _ in range(6):
            state[0] = request
            self._validate_url(request.url)
            remaining = request_deadline - monotonic()
            if remaining <= 0:
                raise SourceError("TIME_LIMIT")
            if self.request_count >= self.max_requests:
                raise SourceError("REQUEST_LIMIT")
            request.extensions["timeout"] = httpx.Timeout(remaining).as_dict()
            self.request_count += 1
            response = self._client.send(request, stream=True)
            state[1] = response.status_code
            try:
                if response.is_redirect and response.next_request is not None:
                    next_request = response.next_request
                    if request.method != "GET" and request.url.host != next_request.url.host:
                        raise SourceError("UNSAFE_REDIRECT")
                    request = next_request
                    continue
                return self._read_response(response, request_deadline)
            finally:
                response.close()
        raise SourceError("REDIRECT_LIMIT")

    def _request(
        self,
        method: str,
        url: str,
        *,
        params: Mapping[str, RequestScalar] | None = None,
        data: Mapping[str, RequestScalar] | None = None,
    ) -> httpx.Response:
        started = monotonic()
        state: list[httpx.Request | int | None] = [None, None]
        try:
            query_params = (
                {k: v for k, v in params.items() if v is not None} if params is not None else None
            )
            form_data = (
                {k: str(v) for k, v in data.items() if v is not None} if data is not None else None
            )
            request = self._client.build_request(method, url, params=query_params, data=form_data)
            state[0] = request
            request_deadline = min(self.deadline, monotonic() + self.timeout_seconds)
            return self._send_with_redirects(request, request_deadline, state)
        except SourceError as error:
            req = state[0] if isinstance(state[0], httpx.Request) else None
            status = state[1] if isinstance(state[1], int) else None
            self._log_failure(req, status, started, error)
            raise
        except httpx.TimeoutException:
            req = state[0] if isinstance(state[0], httpx.Request) else None
            status = state[1] if isinstance(state[1], int) else None
            error = SourceError("TIME_LIMIT")
            self._log_failure(req, status, started, error)
            raise error from None
        except (httpx.HTTPError, httpx.InvalidURL, ValueError):
            req = state[0] if isinstance(state[0], httpx.Request) else None
            status = state[1] if isinstance(state[1], int) else None
            error = SourceError("HTTP_FAILURE")
            self._log_failure(req, status, started, error)
            raise error from None

    def _log_failure(
        self,
        request: httpx.Request | None,
        status: int | None,
        started: float,
        error: SourceError,
    ) -> None:
        if self._logger is None:
            return
        self._logger.error(
            "http.request_failed",
            "Source request failed",
            method=request.method if request is not None else None,
            host=request.url.host if request is not None else None,
            path=request.url.path if request is not None else None,
            status=status,
            elapsed_ms=round((monotonic() - started) * 1000),
            request_count=self.request_count,
            error_code=str(error),
        )
