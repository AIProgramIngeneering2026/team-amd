import json
import os
import tempfile
import threading
import time
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch
from uuid import UUID

import httpx
from fastapi.testclient import TestClient

from api.app import create_app
from api.hapi_http import HapiHttpSource
from core.errors import DomainError
from core.job import JobState
from tests.hapi_fake import HapiFake, HapiFakeReply
from tests.test_hapi_integration import BODY, SCALAR_ROWS, dataset_count, json_reply, scalar_payload


SECRET = "p7-synthetic-secret-0b40f2"
HEADER = "X-Correlation-ID"


def wait_for_terminal(client, job_id):
    deadline = time.monotonic() + 6
    while time.monotonic() < deadline:
        response = client.get("/v1/jobs/" + job_id)
        if response.json()["status"] in ("Completed", "Failed"):
            return response
        time.sleep(0.03)
    raise AssertionError("Background Job did not finish")


def messages(capture):
    return [json.loads(record.getMessage()) for record in capture.records]


class TestBackgroundObservability(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "app.sqlite3"

    def assert_safe(self, capture):
        self.assertNotIn(SECRET, "\n".join(capture.output))
        allowed = {"time", "level", "event", "correlation_id", "job_id", "operation",
                   "outcome", "error_code", "status_code", "attempt"}
        for event in messages(capture):
            self.assertTrue({"time", "level", "event"} <= event.keys())
            self.assertTrue(event.keys() <= allowed)

    def assert_linked(self, capture, job_id, post_id, read_id, expected):
        self.assertNotEqual(post_id, read_id)
        self.assertEqual(UUID(post_id).hex, post_id)
        self.assertEqual(UUID(read_id).hex, read_id)
        events = messages(capture)
        worker = [e for e in events if e.get("job_id") == job_id and e["event"] in (
            "job.started", "job.finished", "hapi.attempt.started", "hapi.attempt.finished"
        )]
        self.assertEqual([e["event"] for e in worker].count("job.started"), 1)
        finishes = [e for e in worker if e["event"] == "job.finished"]
        self.assertEqual(len(finishes), 1)
        self.assertEqual(finishes[0]["outcome"], expected)
        self.assertTrue(all(e.get("correlation_id") == post_id and e.get("operation") == "import"
                            for e in worker))
        for request_id in (post_id, read_id):
            matching = [e for e in events if e["event"] == "http.request.finished"
                        and e.get("correlation_id") == request_id]
            self.assertEqual(len(matching), 1)
            self.assertEqual(matching[0]["job_id"], job_id)
        return finishes[0]

    def test_background_success_links_distinct_requests_and_deduplicates(self):
        gate = threading.Event()
        payload = scalar_payload(SCALAR_ROWS)
        payload["description"] = SECRET
        reply = json_reply(payload, before_headers=gate)
        with HapiFake((reply,)) as fake:
            source = HapiHttpSource(fake.base_url, attempt_timeout=8, operation_timeout=10)
            app = create_app(self.path, source, background_jobs=True)
            with self.assertLogs("amd.events", level="INFO") as capture:
                with TestClient(app) as client:
                    headers = {"Idempotency-Key": SECRET, HEADER: SECRET}
                    receipt = client.post("/v1/jobs", json=BODY, headers=headers)
                    self.assertEqual(receipt.status_code, 201)
                    job_id = receipt.json()["jobId"]
                    post_id = receipt.headers[HEADER]
                    try:
                        self.assertTrue(fake.wait_for_requests(1))
                        pending = client.get("/v1/jobs/" + job_id)
                        self.assertEqual(pending.json()["status"], "Downloading")
                        self.assertNotEqual(post_id, pending.headers[HEADER])
                        replay = client.post("/v1/jobs", json=BODY, headers=headers)
                        self.assertEqual(replay.json(), receipt.json())
                        self.assertNotEqual(replay.headers[HEADER], post_id)
                        self.assertEqual(len(fake.requests), 1)
                    finally:
                        gate.set()
                    final = wait_for_terminal(client, job_id)
                    read_id = final.headers[HEADER]
                    self.assertEqual(final.json()["status"], "Completed")
                    result = client.get("/v1/jobs/" + job_id + "/result")
                    self.assertEqual(result.status_code, 200)
                    self.assertEqual(result.json()["content"]["records"], SCALAR_ROWS)
                    self.assertEqual(dataset_count(app), 1)
                    invalid = client.get("/v1/jobs/" + SECRET + "?token=" + SECRET)
                    self.assertEqual(invalid.status_code, 404)
                    invalid_id = invalid.headers[HEADER]
            self.assertEqual(len(fake.requests), 1)
        self.assert_safe(capture)
        self.assert_linked(capture, job_id, post_id, read_id, "completed")
        invalid_event = next(e for e in messages(capture)
                             if e["event"] == "http.request.finished" and e.get("correlation_id") == invalid_id)
        self.assertNotIn("job_id", invalid_event)

    def test_background_failure_investigation(self):
        outage = HapiFakeReply(503, {"Content-Type": "text/plain", "Retry-After": "0"},
                               SECRET.encode())
        with HapiFake((outage, outage, json_reply(scalar_payload(SCALAR_ROWS)))) as fake:
            app = create_app(self.path, HapiHttpSource(fake.base_url), background_jobs=True)
            with self.assertLogs("amd.events", level="INFO") as capture:
                with TestClient(app) as client:
                    receipt = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": SECRET})
                    self.assertEqual(receipt.status_code, 201)
                    job_id = receipt.json()["jobId"]
                    post_id = receipt.headers[HEADER]
                    status = wait_for_terminal(client, job_id)
                    self.assertEqual(status.json()["status"], "Failed")
                    result = client.get(f"/v1/jobs/{job_id}/result")
                    self.assertEqual(result.status_code, 503)
                    self.assertEqual(result.json()["code"], "intermagnet_unavailable")
                    self.assertEqual(dataset_count(app), 0)
                    replay = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": SECRET})
                    self.assertEqual(replay.json(), receipt.json())
            self.assertEqual(len(fake.requests), 2)
            self.assertEqual(fake.requests[0], fake.requests[1])
        self.assert_safe(capture)
        finish = self.assert_linked(capture, job_id, post_id, status.headers[HEADER], "failed")
        self.assertEqual(finish["error_code"], "intermagnet_unavailable")
        attempts = [e for e in messages(capture) if e["event"] == "hapi.attempt.finished"]
        self.assertEqual([e["attempt"] for e in attempts], [1, 2])
        self.assertTrue(all(e["outcome"] == "failed" and e["error_code"] == "intermagnet_unavailable"
                            for e in attempts))
        if os.environ.get("AMD_PRINT_P7_EVENTS") == "1":
            for event in messages(capture):
                if event.get("correlation_id") in (post_id, status.headers[HEADER], result.headers[HEADER]):
                    print(json.dumps(event, separators=(",", ":")))

    def test_lifespan_shutdown_waits_for_running_background_job(self):
        gate, shutdown_entered = threading.Event(), threading.Event()

        class WatchedExecutor(ThreadPoolExecutor):
            def shutdown(self, *args, **kwargs):
                shutdown_entered.set()
                super().shutdown(*args, **kwargs)

        with HapiFake((json_reply(scalar_payload(SCALAR_ROWS), before_headers=gate),)) as fake:
            app = create_app(self.path, HapiHttpSource(fake.base_url, attempt_timeout=8,
                                                      operation_timeout=10), background_jobs=True)

            def run_and_close():
                with TestClient(app) as client:
                    receipt = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": "shutdown"})
                    self.assertEqual(receipt.status_code, 201)
                return receipt

            with self.assertLogs("amd.events", level="INFO") as capture:
                with ThreadPoolExecutor(max_workers=1) as driver, patch("api.app.ThreadPoolExecutor", WatchedExecutor):
                    pending = driver.submit(run_and_close)
                    try:
                        self.assertTrue(fake.wait_for_requests(1))
                        self.assertTrue(shutdown_entered.wait(5))
                        self.assertFalse(pending.done())
                    finally:
                        gate.set()
                    receipt = pending.result(timeout=10)
            self.assertEqual(app.state.jobs.get(receipt.json()["jobId"]).state, JobState.COMPLETED)
            self.assertEqual(dataset_count(app), 1)
        finished = next(e for e in messages(capture) if e["event"] == "job.finished")
        self.assertEqual(finished["correlation_id"], receipt.headers[HEADER])
        self.assertEqual(finished["outcome"], "completed")

    def test_completion_failure_never_logs_success(self):
        source = HapiHttpSource("http://127.0.0.1:1/hapi",
                                transport=httpx.MockTransport(
                                    lambda _: httpx.Response(200, json=scalar_payload(SCALAR_ROWS))))
        app = create_app(self.path, source)
        save = app.state.jobs.save_state

        def fail_completion(job, previous):
            if job.state == JobState.COMPLETED:
                raise DomainError("storage_error", SECRET, {"private": SECRET})
            save(job, previous)

        with self.assertLogs("amd.events", level="INFO") as capture:
            with TestClient(app) as client, patch.object(app.state.jobs, "save_state", fail_completion):
                receipt = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": SECRET})
                self.assertEqual(client.get(f"/v1/jobs/{receipt.json()['jobId']}/result").status_code, 500)
                self.assertEqual(dataset_count(app), 0)
        self.assert_safe(capture)
        finishes = [e for e in messages(capture) if e["event"] == "job.finished"]
        self.assertEqual([(e["outcome"], e["error_code"]) for e in finishes],
                         [("failed", "storage_error")])

    def test_unexpected_source_error_code_and_exception_text_are_redacted(self):
        class PrivateSource:
            def fetch(self, parameters):
                raise DomainError(SECRET, SECRET, {"private": SECRET})

        app = create_app(self.path, PrivateSource())
        with self.assertLogs("amd.events", level="INFO") as capture:
            with TestClient(app) as client:
                receipt = client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": SECRET})
                self.assertEqual(client.get(f"/v1/jobs/{receipt.json()['jobId']}/result").status_code, 500)
        self.assert_safe(capture)
        event = next(e for e in messages(capture) if e["event"] == "job.finished")
        self.assertEqual(event["error_code"], "internal_error")
