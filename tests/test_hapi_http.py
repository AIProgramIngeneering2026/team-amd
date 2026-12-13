import errno
import gzip
import json
import socket
import ssl
import unittest
from unittest.mock import patch

import anyio
import httpx

from api.hapi_http import HapiHttpError, HapiHttpSource


BASE_URL = "https://hapi.example/GIN_V1/hapi"
PARAMETERS = {
    "observatory_id": "ARS", "publication_state": "adjusted",
    "cadence": "PT1M", "components": "xyzf",
    "start": "2026-09-30T03:00:00.125+03:00", "stop": "2026-09-30T00:02:00Z",
}


def payload(code=1200, records=None):
    return {
        "HAPI": "3.1",
        "status": {"code": code, "message": "fixture"},
        "format": "json",
        "startDate": "2026-09-01T00:00:00.000Z",
        "stopDate": "2026-10-01T00:00:00.000Z",
        "parameters": [
            {"name": "Time", "type": "isotime", "units": "UTC", "length": 24, "fill": None},
            {"name": "X", "type": "double", "units": "nT", "fill": "99999.0"},
        ],
        "data": [["2026-09-30T00:01:00.000Z", 123.0]] if records is None else records,
    }


class TrackingStream(httpx.AsyncByteStream):
    def __init__(self, chunks, stall=False):
        self.chunks = chunks
        self.stall = stall
        self.closed = False
        self.reads = 0

    async def __aiter__(self):
        for chunk in self.chunks:
            self.reads += 1
            yield chunk
        if self.stall:
            await anyio.sleep_forever()

    async def aclose(self):
        await anyio.sleep(0)
        self.closed = True


class TestHapiHttpSource(unittest.TestCase):
    @staticmethod
    def run_attempt(handler, *, attempt_timeout=4.0, **config):
        transport = httpx.MockTransport(handler)
        source = HapiHttpSource(BASE_URL, transport=transport, attempt_timeout=attempt_timeout, **config)

        async def execute():
            async with httpx.AsyncClient(transport=transport, trust_env=False) as client:
                return await source._attempt(client, PARAMETERS, attempt_timeout)

        return anyio.run(execute)

    def send(self, response, **config):
        requests = []

        async def handler(request):
            requests.append(request)
            return response

        try:
            return self.run_attempt(handler, **config)
        finally:
            self.assertEqual(len(requests), 1)

    def test_fetch_when_json_response_is_valid_preserves_raw_and_builds_get(self):
        async def handler(request):
            self.assertEqual(request.method, "GET")
            self.assertEqual(request.url.path, "/GIN_V1/hapi/data")
            self.assertEqual(dict(request.url.params), {
                "dataset": "ars/adjusted/PT1M/xyzf",
                "start": "2026-09-30T00:00:00.125000Z", "stop": "2026-09-30T00:02:00Z",
                "format": "json", "include": "header",
            })
            self.assertEqual(request.headers["Accept"], "application/json")
            self.assertEqual(request.headers["Accept-Encoding"], "identity")
            self.assertEqual(request.content, b"")
            return httpx.Response(200, headers={"Content-Type": "Application/JSON; charset=utf-8"},
                                  content=raw.encode("utf-8"))

        raw = json.dumps(payload(), indent=2)
        source = HapiHttpSource(BASE_URL + "/", transport=httpx.MockTransport(handler))

        result = anyio.run(source.fetch_async, PARAMETERS)

        self.assertEqual(result.dataset_id, "ars/adjusted/PT1M/xyzf")
        self.assertEqual(result.status, 1200)
        self.assertEqual(result.body, raw)
        self.assertEqual(result.payload, json.loads(raw))
        self.assertNotIn("data", result.metadata)

    def test_fetch_when_empty_dataset_is_valid_accepts_both_hapi_codes(self):
        for code in (1200, 1201):
            with self.subTest(code=code):
                result = self.send(httpx.Response(200, json=payload(code, [])))
                self.assertEqual(result.status, code)
                self.assertEqual(result.payload["data"], [])

    def test_fetch_when_http_contract_is_violated_rejects_readable_json(self):
        cases = (
            (200, {"Content-Type": "text/plain"}),
            (200, {}),
            (200, [("Content-Type", "application/json"), ("Content-Type", "text/plain")]),
            (204, {"Content-Type": "application/json"}),
            (206, {"Content-Type": "application/json"}),
            (307, {"Content-Type": "application/json", "Location": "https://elsewhere.test/"}),
            (503, {"Content-Type": "text/plain"}),
        )
        raw = json.dumps(payload()).encode("utf-8")
        for status, headers in cases:
            with self.subTest(status=status, headers=headers):
                with self.assertRaises(HapiHttpError) as thrown:
                    self.send(httpx.Response(status, headers=headers, content=raw))
                self.assertEqual(thrown.exception.code, "intermagnet_invalid_response")
                self.assertFalse(thrown.exception.retryable)

    def test_fetch_when_response_ignores_identity_rejects_without_decompressing(self):
        raw = gzip.compress(json.dumps(payload()).encode("utf-8"))
        stream = TrackingStream([raw])
        with self.assertRaises(HapiHttpError) as thrown:
            self.send(httpx.Response(
                200,
                headers={"Content-Type": "application/json", "Content-Encoding": "gzip"},
                stream=stream,
            ))
        self.assertEqual(thrown.exception.code, "intermagnet_invalid_response")
        self.assertEqual(stream.reads, 0)
        self.assertTrue(stream.closed)

    def test_fetch_when_gateway_claims_json_distinguishes_generic_and_broken_hapi(self):
        cases = (
            ({"error": "busy"}, "intermagnet_unavailable", True),
            ({"status": 503}, "intermagnet_unavailable", True),
            ({"parameters": [], "data": []}, "intermagnet_invalid_response", False),
            ({"HAPI": "3.1"}, "intermagnet_invalid_response", False),
            ({"status": {"code": True}}, "intermagnet_invalid_response", False),
        )
        for body, code, retryable in cases:
            with self.subTest(body=body):
                with self.assertRaises(HapiHttpError) as thrown:
                    self.send(httpx.Response(503, json=body))
                self.assertEqual((thrown.exception.code, thrown.exception.retryable),
                                 (code, retryable))

    def test_attempt_when_upstream_fails_classifies_without_repeating_get(self):
        invalid = "intermagnet_invalid_response"
        unavailable = "intermagnet_unavailable"
        rejected = "intermagnet_request_rejected"
        cases = (
            (200, 1406, invalid, False),
            (400, 1200, invalid, False),
            (404, 1406, "dataset_unavailable", False),
            (400, 1408, rejected, False),
            (500, 1500, unavailable, True),
            (500, 1499, invalid, False),
            (500, 1599, invalid, False),
            (501, 1500, unavailable, False),
            (503, 1406, invalid, False),
            (503, 1501, unavailable, True),
            (503, None, unavailable, True),
            (429, None, unavailable, False),
            (403, None, rejected, False),
            (505, None, unavailable, False),
            (500, None, invalid, False),
        )
        for status, hapi, expected, retryable in cases:
            with self.subTest(status=status, hapi=hapi):
                headers = {"Retry-After": "2"}
                if hapi is None:
                    response = httpx.Response(status, text="proxy error", headers=headers)
                else:
                    response = httpx.Response(
                        status, json={"HAPI": "3.1", "status": {"code": hapi, "message": "error"}},
                        headers=headers,
                    )
                with self.assertRaises(HapiHttpError) as thrown:
                    self.send(response)
                error = thrown.exception
                self.assertEqual((error.code, error.retryable), (expected, retryable))
                self.assertEqual(error.retry_after, "2" if retryable and status == 503 else None)

    def test_fetch_when_mandatory_fields_are_wrong_rejects_payload(self):
        invalid_fields = (
            ("HAPI", "3.3"), ("status", None),
            ("status", {"code": True, "message": "ok"}),
            ("status", {"code": 1200.0, "message": "ok"}),
            ("status", {"code": 1200}),
            ("format", "csv"), ("startDate", 123), ("stopDate", ""),
            ("parameters", []), ("parameters", [{"name": "Time", "type": []}]),
            ("parameters", [dict(payload()["parameters"][0], length=True)]),
            ("data", {}), ("data", [{"X": 1}]),
            ("status", {"code": 1201, "message": "No data"}),
        )
        for key, value in invalid_fields:
            with self.subTest(key=key, value=value):
                body = payload()
                body[key] = value
                with self.assertRaises(HapiHttpError) as thrown:
                    self.send(httpx.Response(200, json=body))
                self.assertEqual(thrown.exception.code, "intermagnet_invalid_response")
                self.assertFalse(thrown.exception.retryable)

    def test_fetch_when_json_is_invalid_rejects_before_returning_result(self):
        baseline = json.dumps(payload())
        samples = [b"\xff", b"[]", b"{", b""]
        samples.extend(
            baseline.replace("123.0", token).encode("utf-8")
            for token in ("NaN", "Infinity", "-Infinity", "1e99999", "9" * 310, '"\\ud800"')
        )
        samples.append(b'{"HAPI":"3.1",' + baseline.encode("utf-8")[1:])
        for sample in samples:
            with self.subTest(prefix=sample[:45]):
                with self.assertRaises(HapiHttpError) as thrown:
                    self.send(httpx.Response(200, content=sample,
                                             headers={"Content-Type": "application/json"}))
                self.assertEqual(thrown.exception.code, "intermagnet_invalid_response")
                self.assertFalse(thrown.exception.retryable)

    def test_attempt_when_transport_fails_separates_retryable_and_permanent_causes(self):
        reset = httpx.ReadError("read failed")
        reset.__cause__ = ConnectionResetError(errno.ECONNRESET, "reset")
        dns = httpx.ConnectError("name lookup failed")
        dns.__cause__ = socket.gaierror(socket.EAI_AGAIN, "try again")
        tls = httpx.ConnectError("tls failed")
        tls.__cause__ = ssl.SSLCertVerificationError("invalid certificate")
        for error, expected_code, retryable in (
            (httpx.ConnectTimeout("timeout"), "intermagnet_unavailable", True),
            (httpx.ReadTimeout("timeout"), "intermagnet_unavailable", True),
            (reset, "intermagnet_unavailable", True),
            (dns, "intermagnet_unavailable", True),
            (tls, "intermagnet_unavailable", False),
            (httpx.ConnectError("unknown"), "intermagnet_unavailable", False),
            (httpx.RemoteProtocolError("unknown framing"), "intermagnet_invalid_response", False),
        ):
            with self.subTest(error=error):
                requests = []

                async def handler(request):
                    requests.append(request)
                    raise error

                with self.assertRaises(HapiHttpError) as thrown:
                    self.run_attempt(handler)
                self.assertEqual((thrown.exception.code, thrown.exception.retryable),
                                 (expected_code, retryable))
                self.assertEqual(len(requests), 1)

    def test_fetch_when_size_limit_is_reached_stops_before_next_chunk(self):
        stream = TrackingStream([b"1234", b"5678", b"not read"])
        with self.assertRaises(HapiHttpError) as thrown:
            self.send(httpx.Response(200, headers={"Content-Type": "application/json"},
                                     stream=stream), max_body_bytes=7)
        self.assertEqual(thrown.exception.code, "intermagnet_invalid_response")
        self.assertEqual(stream.reads, 2)
        self.assertTrue(stream.closed)

    def test_fetch_when_body_size_equals_limit_accepts_json_and_closes_stream(self):
        body = json.dumps(payload()).encode("utf-8")
        stream = TrackingStream([body[:50], body[50:]])
        result = self.send(httpx.Response(200, headers={"Content-Type": "application/json"},
                                         stream=stream), max_body_bytes=len(body))
        self.assertEqual(result.body, body.decode("utf-8"))
        self.assertTrue(stream.closed)

    def test_attempt_when_headers_stall_cancels_transport(self):
        calls = []

        async def handler(request):
            calls.append("started")
            try:
                await anyio.sleep_forever()
            finally:
                calls.append("cancelled")

        with self.assertRaises(HapiHttpError) as thrown:
            self.run_attempt(handler, attempt_timeout=0.05)
        self.assertEqual((thrown.exception.code, thrown.exception.retryable),
                         ("intermagnet_unavailable", True))
        self.assertEqual(calls, ["started", "cancelled"])

    def test_attempt_when_body_stalls_cancels_read_and_closes_stream(self):
        stream = TrackingStream([b'{"HAPI":'], stall=True)
        with self.assertRaises(HapiHttpError) as thrown:
            self.send(httpx.Response(200, headers={"Content-Type": "application/json"},
                                     stream=stream), attempt_timeout=0.05)
        self.assertEqual((thrown.exception.code, thrown.exception.retryable),
                         ("intermagnet_unavailable", True))
        self.assertTrue(stream.closed)

    def test_fetch_closes_cancelled_stream_before_retry(self):
        stream = TrackingStream([b'{"HAPI":'], stall=True)
        requests = []

        async def handler(request):
            requests.append(request)
            if len(requests) == 1:
                return httpx.Response(200, headers={"Content-Type": "application/json"},
                                      stream=stream)
            self.assertTrue(stream.closed, "The first stream must close before the retry")
            return httpx.Response(200, json=payload())

        source = HapiHttpSource(BASE_URL, transport=httpx.MockTransport(handler),
                                attempt_timeout=0.1, operation_timeout=2)
        result = anyio.run(source.fetch_async, PARAMETERS)
        self.assertEqual(result.payload, payload())
        self.assertEqual(len(requests), 2)
        self.assertEqual(requests[0].url, requests[1].url)

    def test_attempt_when_parsed_response_exceeds_deadline_discards_result(self):
        with patch("api.hapi_http.anyio.current_time", return_value=float("inf")):
            with self.assertRaises(HapiHttpError) as thrown:
                self.send(httpx.Response(200, json=payload()))
        self.assertEqual((thrown.exception.code, thrown.exception.retryable),
                         ("intermagnet_unavailable", True))

    def test_configuration_when_base_url_or_limits_are_invalid_fails_early(self):
        for url in ("", "hapi", "ftp://test/hapi", "http://nonlocal.test/hapi",
                    "https://user:pw@test/hapi", "https://test/hapi?q=1",
                    "https://test/hapi#part", "https://test:65536/hapi",
                    "https://test\\path/hapi", "https://test/white space"):
            with self.subTest(url=url), self.assertRaisesRegex(ValueError, "AMD_HAPI_BASE_URL"):
                HapiHttpSource(url)
        for value in (True, float("nan"), 0):
            with self.subTest(timeout=value), self.assertRaises(ValueError):
                HapiHttpSource(BASE_URL, attempt_timeout=value)
        for value in (True, float("nan"), float("inf"), 0, -1):
            with self.subTest(operation_timeout=value), self.assertRaisesRegex(ValueError, "operation timeout"):
                HapiHttpSource(BASE_URL, operation_timeout=value)
        with self.assertRaises(ValueError):
            HapiHttpSource(BASE_URL, max_body_bytes=True)
