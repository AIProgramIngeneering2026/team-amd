"""HTTP source for the INTERMAGNET HAPI 3.1 JSON profile."""
import errno
import ipaddress
import json
import math
import socket
import ssl
from datetime import datetime, timezone
from typing import Any, Dict, Optional
from urllib.parse import urlsplit

import anyio
import httpx
from anyio import current_time, sleep

from api.request_context import request_loop_token
from core.events import emit
from api.hapi_policy import ATTEMPT_TIMEOUT, MAX_ATTEMPTS, OPERATION_TIMEOUT, retry_delay
from core.errors import DomainError
from core.intermagnet import HapiResponse


MAX_BODY_BYTES = 8 * 1024 * 1024
GATEWAY_STATUSES = {502, 503, 504}
HAPI_REQUEST_ERRORS = range(1400, 1414)
HAPI_SERVER_ERRORS = {1500, 1501}
PARAMETER_TYPES = ("isotime", "string", "integer", "double")


class HapiHttpError(DomainError):
    """A domain error carrying the transport decision for a possible retry."""

    def __init__(
        self,
        code: str,
        message: str,
        *,
        retryable: bool = False,
        retry_after: Optional[str] = None,
    ):
        super().__init__(code, message)
        self.retryable = retryable
        self.retry_after = retry_after


def _invalid(message: str) -> HapiHttpError:
    return HapiHttpError("intermagnet_invalid_response", message)


def _data_url(base_url: str) -> httpx.URL:
    try:
        if not isinstance(base_url, str) or any(c.isspace() or ord(c) < 32 for c in base_url):
            raise ValueError()
        parts = urlsplit(base_url)
        port = parts.port
        if (
            parts.scheme not in ("http", "https")
            or not parts.hostname
            or parts.username is not None
            or "?" in base_url
            or "#" in base_url
            or "\\" in base_url
            or port == 0
        ):
            raise ValueError()
        if parts.scheme == "http" and parts.hostname != "localhost":
            if not ipaddress.ip_address(parts.hostname).is_loopback:
                raise ValueError()
        return httpx.URL(base_url.rstrip("/") + "/data")
    except (ValueError, httpx.InvalidURL):
        raise ValueError("Invalid AMD_HAPI_BASE_URL") from None


def _utc_parameter(value: str) -> str:
    if value.endswith("Z"):
        value = value[:-1] + "+00:00"
    parsed = datetime.fromisoformat(value)
    if parsed.tzinfo is None:
        raise ValueError()
    return parsed.astimezone(timezone.utc).isoformat().replace("+00:00", "Z")


def _reject_constant(token: str) -> None:
    raise ValueError("Non-JSON numeric constant")


def _parse_float(token: str) -> float:
    number = float(token)
    if not math.isfinite(number):
        raise ValueError("Non-finite JSON number")
    return number


def _parse_int(token: str) -> int:
    if len(token.lstrip("-")) > 309 or not math.isfinite(float(token)):
        raise ValueError("JSON integer outside the supported range")
    return int(token)


def _unique_object(pairs):
    result = dict(pairs)
    if len(pairs) != len(result):
        raise ValueError("Duplicate JSON key")
    return result


def _decode(body: bytes):
    try:
        raw = body.decode("utf-8")
        payload = json.loads(
            raw,
            parse_constant=_reject_constant,
            parse_float=_parse_float,
            parse_int=_parse_int,
            object_pairs_hook=_unique_object,
        )
        if not isinstance(payload, dict):
            raise ValueError()
        if "\\u" in raw:
            # JSON can escape an unpaired surrogate that SQLite cannot store.
            json.dumps(payload, ensure_ascii=False).encode("utf-8")
    except (ValueError, RecursionError):
        raise _invalid("Invalid HAPI JSON object") from None
    return raw, payload


def _status_code(payload: Dict[str, Any]) -> int:
    status = payload.get("status")
    if (
        payload.get("HAPI") not in ("3.1", "3.1.0")
        or not isinstance(status, dict)
        or type(status.get("code")) is not int
        or not isinstance(status.get("message"), str)
    ):
        raise _invalid("Invalid HAPI version or status")
    return status["code"]


def _valid_parameters(parameters) -> bool:
    if not isinstance(parameters, list) or not parameters:
        return False
    names = set()
    for parameter in parameters:
        if not isinstance(parameter, dict):
            return False
        name = parameter.get("name")
        kind = parameter.get("type")
        fill = parameter.get("fill")
        units = parameter.get("units")
        if (
            not isinstance(name, str)
            or not name.strip()
            or name.casefold() in names
            or kind not in PARAMETER_TYPES
            or "fill" not in parameter
            or (fill is not None and not isinstance(fill, str))
            or "units" not in parameter
            or not isinstance(units, (str, list, type(None)))
        ):
            return False
        if kind in ("string", "isotime"):
            length = parameter.get("length")
            if type(length) is not int or length < 1:
                return False
        names.add(name.casefold())
    time = parameters[0]
    return time["type"] == "isotime" and time["units"] == "UTC" and time["fill"] is None


def _success(dataset_id: str, raw: str, payload: Dict[str, Any], code: int) -> HapiResponse:
    records = payload.get("data")
    if (
        payload.get("format") != "json"
        or any(not isinstance(payload.get(key), str) or not payload[key].strip()
               for key in ("startDate", "stopDate"))
        or not _valid_parameters(payload.get("parameters"))
        or not isinstance(records, list)
        or (code == 1201 and records)
        or any(not isinstance(row, list) for row in records)
    ):
        raise _invalid("Invalid HAPI JSON data or metadata")
    metadata = {key: value for key, value in payload.items() if key != "data"}
    return HapiResponse(dataset_id, code, metadata, raw, payload)


def _media_type(response: httpx.Response) -> str:
    values = response.headers.get_list("content-type")
    encoding = response.headers.get_list("content-encoding")
    if len(values) > 1 or (encoding and [x.lower().strip() for x in encoding] != ["identity"]):
        raise _invalid("Unsupported HAPI response headers")
    return values[0].split(";", 1)[0].strip().lower() if values else ""


def _error_response(
    response: httpx.Response, code: Optional[int]
) -> HapiHttpError:
    status = response.status_code
    if code is not None and not (
        (400 <= status < 500 and code in HAPI_REQUEST_ERRORS)
        or (500 <= status < 600 and code in HAPI_SERVER_ERRORS)
    ):
        return _invalid("HTTP and HAPI status disagree or are unsupported")

    if status == 429 or 500 <= status < 600:
        retryable = status in GATEWAY_STATUSES or status == 500
        return HapiHttpError(
            "intermagnet_unavailable",
            "INTERMAGNET HTTP service unavailable",
            retryable=retryable,
            retry_after=response.headers.get("retry-after") if status == 503 else None,
        )
    if status not in (401, 403) and code in (1406, 1407):
        return HapiHttpError("dataset_unavailable", "INTERMAGNET dataset unavailable")
    return HapiHttpError("intermagnet_request_rejected", "INTERMAGNET rejected the request")


def _transport_failure(error: httpx.TransportError) -> HapiHttpError:
    if isinstance(error, httpx.ProtocolError):
        return _invalid("Invalid or incomplete INTERMAGNET HTTP exchange")
    retryable = isinstance(error, (httpx.ConnectTimeout, httpx.ReadTimeout))
    if isinstance(error, (httpx.ConnectError, httpx.ReadError)):
        cause = error.__cause__
        while cause is not None:
            if isinstance(cause, ssl.SSLError):
                retryable = False
                break
            if isinstance(cause, socket.gaierror):
                retryable = cause.errno == socket.EAI_AGAIN
                break
            if isinstance(cause, OSError) and cause.errno in (errno.ECONNRESET, errno.ECONNABORTED):
                retryable = True
                break
            cause = cause.__cause__
    return HapiHttpError("intermagnet_unavailable", "INTERMAGNET transport failed", retryable=retryable)


class HapiHttpSource:
    """Bounded HTTP operation for a synchronous FastAPI route or an async caller."""

    def __init__(
        self,
        base_url: str,
        *,
        transport: Optional[httpx.AsyncBaseTransport] = None,
        attempt_timeout: float = ATTEMPT_TIMEOUT,
        max_body_bytes: int = MAX_BODY_BYTES,
        operation_timeout: float = OPERATION_TIMEOUT,
    ):
        self._url = _data_url(base_url)
        if type(attempt_timeout) not in (float, int) or not 0 < attempt_timeout < math.inf:
            raise ValueError("HAPI attempt timeout must be positive and finite")
        if type(operation_timeout) not in (float, int) or not 0 < operation_timeout < math.inf:
            raise ValueError("HAPI operation timeout must be positive and finite")
        if type(max_body_bytes) is not int or max_body_bytes <= 0:
            raise ValueError("HAPI response limit must be a positive integer")
        self._attempt_timeout = attempt_timeout
        self._operation_timeout = operation_timeout
        self._max_body_bytes = max_body_bytes
        self._transport = transport

    def fetch(self, parameters: Dict[str, Any]) -> HapiResponse:
        return anyio.from_thread.run(self.fetch_async, parameters, token=request_loop_token.get())

    async def fetch_async(self, parameters: Dict[str, Any]) -> HapiResponse:
        deadline = current_time() + self._operation_timeout
        result = None
        async with httpx.AsyncClient(
            transport=self._transport, follow_redirects=False, trust_env=False
        ) as client:
            # The client is closed after leaving the operation's cancellation scope.
            with anyio.CancelScope(deadline=deadline):
                for attempt in range(1, MAX_ATTEMPTS + 1):
                    remaining = deadline - current_time()
                    if remaining <= 0:
                        break
                    emit("hapi.attempt.started", outcome="started", attempt=attempt)
                    try:
                        result = await self._attempt(
                            client, parameters, min(self._attempt_timeout, remaining)
                        )
                    except HapiHttpError as error:
                        emit("hapi.attempt.finished", outcome="failed", error_code=error.code, attempt=attempt)
                        if not error.retryable or attempt == MAX_ATTEMPTS:
                            raise
                        delay = retry_delay(
                            error.retry_after,
                            now=datetime.now(timezone.utc),
                            remaining=deadline - current_time(),
                        )
                        if delay is None:
                            raise
                        await sleep(delay)
                    else:
                        emit("hapi.attempt.finished", outcome="completed", attempt=attempt)
                        break

        # Synchronous decoding cannot be interrupted at an AnyIO checkpoint.
        if result is None or current_time() >= deadline:
            raise HapiHttpError(
                "intermagnet_unavailable", "INTERMAGNET operation deadline exceeded", retryable=True
            )
        return result

    async def _attempt(
        self, client: httpx.AsyncClient, parameters: Dict[str, Any], timeout: float
    ) -> HapiResponse:
        dataset_id = "/".join((
            parameters["observatory_id"].lower(),
            parameters["publication_state"],
            parameters["cadence"],
            parameters["components"],
        ))
        try:
            start, stop = (_utc_parameter(parameters[name]) for name in ("start", "stop"))
        except (ValueError, OverflowError):
            raise DomainError("invalid_import_request", "Invalid INTERMAGNET time range") from None
        query = {
            "dataset": dataset_id, "start": start, "stop": stop,
            "format": "json", "include": "header",
        }
        request = client.build_request(
            "GET", self._url, params=query,
            headers={"Accept": "application/json", "Accept-Encoding": "identity"},
            timeout=timeout,
        )
        try:
            with anyio.fail_after(timeout) as scope:
                response = await client.send(request, stream=True)
                try:
                    result = await self._read_response(response, dataset_id)
                finally:
                    with anyio.CancelScope(shield=True):
                        await response.aclose()
                if anyio.current_time() >= scope.deadline:
                    raise TimeoutError()
                return result
        except TimeoutError:
            raise HapiHttpError(
                "intermagnet_unavailable", "INTERMAGNET attempt timed out", retryable=True
            ) from None
        except httpx.TransportError as error:
            raise _transport_failure(error) from None

    async def _read_response(self, response: httpx.Response, dataset_id: str) -> HapiResponse:
        status = response.status_code
        if status != 200 and not 400 <= status < 600:
            raise _invalid("Unexpected INTERMAGNET HTTP status")

        mime = _media_type(response)
        intermediary = status in (401, 403, 429) or 501 <= status < 600
        if mime != "application/json" and not (
            intermediary and mime in ("", "text/plain", "text/html")
        ):
            raise _invalid("Expected an INTERMAGNET JSON response")

        body = bytearray()
        async for chunk in response.aiter_bytes():
            if len(chunk) > self._max_body_bytes - len(body):
                raise _invalid("INTERMAGNET response exceeds the size limit")
            body.extend(chunk)
        if mime != "application/json":
            prefix = body.lstrip().removeprefix(b"\xef\xbb\xbf").lstrip()
            if prefix.startswith((b"{", b"[")):
                raise _invalid("JSON body with an incorrect Content-Type")
            raise _error_response(response, None)

        raw, payload = _decode(body)
        status_object = payload.get("status")
        hapi_markers = {"HAPI", "parameters", "data", "format", "startDate", "stopDate"}
        hapi_envelope = bool(hapi_markers.intersection(payload)) or (
            isinstance(status_object, dict) and "code" in status_object
        )
        if intermediary and not hapi_envelope:
            raise _error_response(response, None)

        code = _status_code(payload)
        if status != 200:
            raise _error_response(response, code)
        if code not in (1200, 1201):
            raise _invalid("HTTP success contradicts the HAPI status")
        return _success(dataset_id, raw, payload, code)
