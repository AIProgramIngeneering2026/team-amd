import json
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from email.utils import format_datetime
from pathlib import Path
from unittest.mock import patch

import anyio
import httpx
from fastapi.testclient import TestClient

from api.app import create_app
from api.hapi_http import HapiHttpError, HapiHttpSource
from core.intermagnet import HapiResponse
from tests.hapi_fake import HapiFake, HapiFakeReply
from tests.test_hapi_http import BASE_URL, PARAMETERS
from tests.test_hapi_integration import (
    JSON_HEADERS, SCALAR_ROWS, dataset_count, json_reply, post_import, scalar_payload,
)


UNAVAILABLE = (503, "intermagnet_unavailable")
INVALID = (502, "intermagnet_invalid_response")


def gateway(status=503, retry_after=None):
    headers = {"Content-Type": "text/plain"}
    if retry_after is not None:
        headers["Retry-After"] = retry_after
    return HapiFakeReply(status, headers, b"Upstream temporarily unavailable")


def hapi_reply(http_status, code):
    body = json.dumps({"HAPI": "3.1", "status": {"code": code, "message": "Fixture"}})
    return HapiFakeReply(http_status, JSON_HEADERS, body.encode("utf-8"))


def good_reply():
    return json_reply(scalar_payload(SCALAR_ROWS))


def watch_hapi_chunks(received):
    original = httpx.Response.aiter_bytes

    async def watch(response, *args, **kwargs):
        async for chunk in original(response, *args, **kwargs):
            if response.request.url.path == "/hapi/data":
                received.append(chunk)
            yield chunk

    return patch.object(httpx.Response, "aiter_bytes", watch)


class TestHapiTiming(unittest.TestCase):
    def check_import(self, client, app, error, receipt=None):
        if receipt is None:
            receipt = post_import(client)
        self.assertEqual(receipt.status_code, 201, receipt.text)
        self.assertEqual(receipt.json()["status"], "Created")
        path = "/v1/jobs/" + receipt.json()["jobId"]
        job = client.get(path)
        result = client.get(path + "/result")
        self.assertEqual(job.status_code, 200, job.text)
        if error is None:
            self.assertEqual(job.json()["status"], "Completed")
            self.assertEqual(result.status_code, 200, result.text)
            self.assertEqual(result.json()["content"]["records"], SCALAR_ROWS)
            self.assertEqual(job.json()["datasetId"], result.json()["datasetId"])
            count = 1
        else:
            self.assertEqual(job.json()["status"], "Failed")
            self.assertNotIn("datasetId", job.json())
            self.assertEqual((result.status_code, result.json().get("code")), error, result.text)
            count = 0
        replay = post_import(client)
        self.assertEqual((replay.status_code, replay.json()), (201, receipt.json()))
        visible = client.post("/v1/datasets/query", json={"datasetKind": "raw"})
        self.assertEqual(visible.status_code, 200, visible.text)
        self.assertEqual(len(visible.json()["items"]), count)
        self.assertEqual(dataset_count(app), count)
        self.assertEqual(len(app.state.jobs.all()), 1)

    def assert_requests(self, fake, count):
        requests = fake.requests
        self.assertEqual(len(requests), count)
        self.assertEqual((requests[0].method, requests[0].path), ("GET", "/hapi/data"))
        self.assertEqual(requests[0].query["dataset"], ("ars/quasi-def/PT1M/xyzf",))
        self.assertEqual(requests, (requests[0],) * count)

    def run_import(self, fake, count, error=None, *, source=None, **timings):
        if source is None:
            source = HapiHttpSource(fake.base_url, **timings)
        with tempfile.TemporaryDirectory() as directory:
            app = create_app(Path(directory) / "import.sqlite3", source)
            with TestClient(app) as client:
                self.check_import(client, app, error)
        self.assert_requests(fake, count)

    def test_503_then_success_is_completed_and_replay_remains_local(self):
        with HapiFake((gateway(), good_reply())) as fake:
            self.run_import(fake, count=2)

    def test_supported_temporary_responses_retry(self):
        for first in (hapi_reply(500, 1500), hapi_reply(500, 1501), gateway(502), gateway(504)):
            with self.subTest(status=first.status, body=first.body):
                with HapiFake((first, good_reply())) as fake:
                    self.run_import(fake, count=2)

    def test_two_temporary_failures_end_the_job_without_third_get(self):
        with HapiFake((gateway(), gateway(), good_reply())) as fake:
            self.run_import(fake, count=2, error=UNAVAILABLE)

    def test_permanent_and_contract_failures_do_not_retry(self):
        malformed = scalar_payload([SCALAR_ROWS[0], SCALAR_ROWS[1][:-1]])
        cases = (
            ("missing dataset", hapi_reply(404, 1406), (404, "dataset_unavailable")),
            ("permanent 501", hapi_reply(501, 1500), UNAVAILABLE),
            ("429", gateway(429, "0"), UNAVAILABLE),
            ("contradictory HAPI", hapi_reply(503, 1406), INVALID),
            ("wrong MIME", HapiFakeReply(200, {"Content-Type": "text/plain"}, b"{}"), INVALID),
            ("bad JSON", HapiFakeReply(503, JSON_HEADERS, b"{"), INVALID),
            ("short record", json_reply(malformed), INVALID),
            ("incomplete body", HapiFakeReply(200, {**JSON_HEADERS, "Content-Length": "200"},
                                             chunks=(b'{"HAPI":', b'"3.1"')), INVALID),
        )
        for label, first, error in cases:
            with self.subTest(case=label):
                with HapiFake((first, good_reply())) as fake:
                    self.run_import(fake, count=1, error=error)

    def test_retry_after_is_honored_and_invalid_or_unaffordable_values_stop_retry(self):
        past = format_datetime(datetime(2000, 1, 1, tzinfo=timezone.utc), usegmt=True)
        future = format_datetime(datetime(3000, 1, 1, tzinfo=timezone.utc), usegmt=True)
        for header, count, error in (
            ("1", 2, None), (past, 2, None), ("invalid", 1, UNAVAILABLE),
            ("90", 1, UNAVAILABLE), (future, 1, UNAVAILABLE),
        ):
            with self.subTest(header=header):
                with HapiFake((gateway(retry_after=header), good_reply())) as fake:
                    self.run_import(fake, count, error)

    def test_header_timeout_can_retry_while_budget_remains(self):
        gate = threading.Event()
        first = json_reply(scalar_payload(SCALAR_ROWS), before_headers=gate)
        with HapiFake((first, good_reply())) as fake:
            self.run_import(fake, count=2, attempt_timeout=0.6, operation_timeout=3)
            self.assertFalse(gate.is_set())

    def test_stalled_body_is_cancelled_at_operation_deadline(self):
        gate = threading.Event()
        first = HapiFakeReply(200, JSON_HEADERS, chunks=(b'{"HAPI":', b'"3.1"}'), between_chunks=gate)
        received = []
        with HapiFake((first, good_reply())) as fake, watch_hapi_chunks(received):
            self.run_import(fake, count=1, error=UNAVAILABLE, operation_timeout=0.8)
            self.assertFalse(gate.is_set())
        self.assertEqual(b"".join(received), b'{"HAPI":')

    def test_retry_body_stall_is_bounded_by_remaining_operation_time(self):
        first_gate, second_gate = threading.Event(), threading.Event()
        first = json_reply(scalar_payload(SCALAR_ROWS), before_headers=first_gate)
        second = HapiFakeReply(200, JSON_HEADERS, chunks=(b'{"HAPI":', b'"3.1"}'),
                               between_chunks=second_gate)
        received = []
        with HapiFake((first, second, good_reply())) as fake, watch_hapi_chunks(received):
            source = HapiHttpSource(fake.base_url, attempt_timeout=0.75, operation_timeout=1.55)
            with patch.object(source, "_attempt", wraps=source._attempt) as attempts:
                self.run_import(fake, count=2, error=UNAVAILABLE, source=source)
            first_call, second_call = attempts.call_args_list
            self.assertIs(first_call.args[0], second_call.args[0])
            first_timeout, second_timeout = first_call.args[2], second_call.args[2]
            self.assertEqual(first_timeout, 0.75)
            self.assertGreater(second_timeout, 0)
            self.assertLess(second_timeout, first_timeout)
        self.assertEqual(b"".join(received), b'{"HAPI":')

    def test_steady_drip_of_chunks_cannot_extend_the_absolute_timeout(self):
        raw = good_reply().body
        size = len(raw) // 20
        parts = tuple(raw[index:index + size] for index in range(0, len(raw), size))
        gates = tuple(threading.Event() for _ in parts[1:])
        received = []
        done = threading.Event()
        first = HapiFakeReply(200, JSON_HEADERS, chunks=parts, chunk_gates=gates)

        def drip(fake):
            self.assertTrue(fake.wait_for_requests(1))
            for gate in gates:
                if done.wait(0.10):
                    return
                gate.set()

        with HapiFake((first, good_reply())) as fake, watch_hapi_chunks(received):
            with ThreadPoolExecutor(max_workers=1) as pool:
                sender = pool.submit(drip, fake)
                try:
                    self.run_import(fake, count=1, error=UNAVAILABLE,
                                    attempt_timeout=1.2, operation_timeout=1.2)
                finally:
                    done.set()
                sender.result(timeout=5)
            self.assertFalse(gates[-1].is_set())
        self.assertGreaterEqual(len(received), 3)
        self.assertTrue(raw.startswith(b"".join(received)))

    def test_retry_pause_allows_another_writer_and_deduplicates_concurrent_post(self):
        waiting, release = threading.Event(), threading.Event()

        async def pause(delay):
            self.assertEqual(delay, 0.250)
            waiting.set()
            self.assertTrue(await anyio.to_thread.run_sync(release.wait, 5, abandon_on_cancel=True))

        with tempfile.TemporaryDirectory() as directory, HapiFake((gateway(), good_reply())) as fake:
            db_path = Path(directory) / "import.sqlite3"
            app = create_app(db_path, HapiHttpSource(fake.base_url))
            with TestClient(app) as client, ThreadPoolExecutor(max_workers=1) as pool:
                with patch("api.hapi_http.sleep", pause):
                    pending = pool.submit(post_import, client)
                    try:
                        self.assertTrue(waiting.wait(5))
                        self.assert_requests(fake, count=1)
                        receipt = post_import(client)
                        self.assertEqual(receipt.status_code, 201, receipt.text)
                        job = client.get("/v1/jobs/" + receipt.json()["jobId"])
                        self.assertEqual(job.json()["status"], "Downloading")
                        connection = sqlite3.connect(db_path, timeout=0)
                        try:
                            connection.execute("BEGIN IMMEDIATE")
                            connection.execute("CREATE TABLE writer_retry_probe (value INTEGER)")
                            connection.commit()
                        finally:
                            connection.close()
                    finally:
                        release.set()
                    self.assertEqual(pending.result(timeout=5).json(), receipt.json())
                    self.check_import(client, app, error=None, receipt=receipt)
            self.assert_requests(fake, count=2)


class OperationClock:
    def __init__(self):
        self.time = float(int(anyio.current_time()) + 1)
        self.pauses = []
        self.overshoot = 0.0

    def now(self):
        return self.time

    async def sleep(self, delay):
        self.pauses.append(delay)
        self.time += delay + self.overshoot


class TestOperationBudget(unittest.TestCase):
    SUCCESS = HapiResponse("ars/adjusted/PT1M/xyzf", 1200, {}, "{}")

    @staticmethod
    def temporary(retry_after=None):
        return HapiHttpError("intermagnet_unavailable", "temporary", retryable=True,
                             retry_after=retry_after)

    def operation(self, steps, *, overshoot=0.0, timings=None, utc_now=None):
        async def run():
            clock = OperationClock()
            clock.overshoot = overshoot
            calls = []
            source = HapiHttpSource(BASE_URL, transport=httpx.MockTransport(lambda _: None),
                                    **(timings or {}))

            async def attempt(client, parameters, timeout):
                self.assertIs(parameters, PARAMETERS)
                calls.append((client, timeout))
                duration, outcome = steps[len(calls) - 1]
                clock.time += duration
                if isinstance(outcome, HapiHttpError):
                    raise outcome
                return outcome

            with patch.object(source, "_attempt", attempt):
                with patch("api.hapi_http.current_time", clock.now), patch("api.hapi_http.sleep", clock.sleep):
                    with patch("api.hapi_http.datetime", wraps=datetime) as wall_clock:
                        if utc_now is not None:
                            wall_clock.now.return_value = utc_now
                        try:
                            result = await source.fetch_async(PARAMETERS)
                        except HapiHttpError as error:
                            result = error
            self.assertTrue(all(client.is_closed for client, _ in calls))
            if len(calls) == 2:
                self.assertIs(calls[0][0], calls[1][0])
            return result, [timeout for _, timeout in calls], clock.pauses

        return anyio.run(run)

    def test_default_four_and_eight_seconds_bound_second_attempt(self):
        result, timeouts, pauses = self.operation([(4.0, self.temporary()), (0, self.SUCCESS)])
        self.assertIs(result, self.SUCCESS)
        self.assertEqual(timeouts, [4.0, 3.75])
        self.assertEqual(pauses, [0.250])

    def test_reading_an_absolute_retry_after_uses_utc_then_a_monotonic_delay(self):
        result, timeouts, pauses = self.operation(
            [(3.5, self.temporary("Wed, 21 Oct 2015 07:28:02 GMT")), (0, self.SUCCESS)],
            utc_now=datetime(2015, 10, 21, 7, 28, tzinfo=timezone.utc),
        )
        self.assertIs(result, self.SUCCESS)
        self.assertEqual(timeouts, [4.0, 2.5])
        self.assertEqual(pauses, [2.0])

    def test_unusable_retry_after_preserves_first_error_without_sleep(self):
        for retry_after in ("broken", "4", "60"):
            with self.subTest(retry_after=retry_after):
                error = self.temporary(retry_after)
                result, timeouts, pauses = self.operation([(4.0, error)])
                self.assertIs(result, error)
                self.assertEqual(timeouts, [4.0])
                self.assertEqual(pauses, [])

    def test_expired_budget_during_pause_does_not_start_second_get(self):
        result, timeouts, pauses = self.operation([(4.0, self.temporary())], overshoot=4.0)
        self.assertEqual(result.code, "intermagnet_unavailable")
        self.assertIn("deadline", result.message)
        self.assertEqual(timeouts, [4.0])
        self.assertEqual(pauses, [0.250])

    def test_late_success_is_discarded_before_return(self):
        result, timeouts, pauses = self.operation([(2.0, self.SUCCESS)],
                                                   timings={"operation_timeout": 2.0})
        self.assertEqual(result.code, "intermagnet_unavailable")
        self.assertIn("deadline", result.message)
        self.assertEqual(timeouts, [2.0])
        self.assertEqual(pauses, [])

    def test_permanent_or_second_failure_remains_final(self):
        permanent = HapiHttpError("intermagnet_invalid_response", "invalid")
        second = self.temporary("0")
        for steps, expected, pauses in (
            ([(0, permanent)], permanent, []),
            ([(0, self.temporary()), (0, second)], second, [0.250]),
        ):
            with self.subTest(code=expected.code):
                result, timeouts, actual_pauses = self.operation(steps)
                self.assertIs(result, expected)
                self.assertEqual(timeouts, [4.0] * len(steps))
                self.assertEqual(actual_pauses, pauses)
