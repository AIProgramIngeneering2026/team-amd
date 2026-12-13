import json
import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import anyio
import httpx
from fastapi.testclient import TestClient

from api.app import create_app
from api.hapi_http import HapiHttpSource
from core.errors import DomainError
from core.job import JobState
from tests.test_api import BODY
from tests.test_hapi_http import BASE_URL, payload
from tests.test_import_tool import FakeIntermagnetSource


class TestHapiPublicAPI(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.db_path = Path(directory.name) / "test.sqlite3"

    @staticmethod
    def post(client, key="hapi-job"):
        return client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": key})

    def assert_failed(self, client, app, receipt, code, http_status):
        self.assertEqual(receipt.status_code, 201, receipt.text)
        self.assertEqual(receipt.json()["status"], "Created")
        path = "/v1/jobs/" + receipt.json()["jobId"]
        status = client.get(path)
        self.assertEqual(status.json()["status"], "Failed")
        self.assertNotIn("datasetId", status.json())
        result = client.get(path + "/result")
        self.assertEqual(result.status_code, http_status, result.text)
        self.assertEqual(result.json()["code"], code)
        self.assertEqual(client.post("/v1/datasets/query", json={"datasetKind": "raw"}).json()["items"], [])
        with app.state.db.transaction() as connection:
            self.assertEqual(connection.execute("SELECT count(*) FROM datasets").fetchone()[0], 0)

    def test_import_when_configured_url_is_used_reaches_adapter_and_persists_result(self):
        requests = []

        async def handler(request):
            requests.append(request)
            return httpx.Response(200, json=payload())

        class ConfiguredSource(HapiHttpSource):
            def __init__(self, base_url):
                super().__init__(base_url, transport=httpx.MockTransport(handler))

        with patch.dict(os.environ, AMD_HAPI_BASE_URL="http://127.0.0.1:9876/hapi"):
            with patch("api.app.HapiHttpSource", ConfiguredSource):
                app = create_app(self.db_path)
        with TestClient(app) as client:
            receipt = self.post(client)
            self.assertEqual(receipt.status_code, 201, receipt.text)
            path = "/v1/jobs/" + receipt.json()["jobId"]
            self.assertEqual(client.get(path).json()["status"], "Completed")
            result = client.get(path + "/result")
            self.assertEqual(result.status_code, 200, result.text)
            dataset = result.json()
            self.assertEqual(dataset["recordCount"], 1)
            self.assertEqual(dataset["observatoryId"], "ARS")
            self.assertEqual(dataset["provenance"]["intermagnet_dataset_id"], "ars/adjusted/PT1M/xyzf")
            self.assertEqual(client.get("/openapi.json").json(),
                             json.loads(Path("docs/api/openapi.json").read_text(encoding="utf-8")))
        self.assertEqual(len(requests), 1)
        self.assertEqual(requests[0].url.host, "127.0.0.1")
        self.assertEqual(requests[0].url.port, 9876)
        self.assertEqual(requests[0].url.path, "/hapi/data")

    def test_import_when_explicit_source_is_present_ignores_configuration(self):
        source = FakeIntermagnetSource()
        with patch.dict(os.environ, AMD_HAPI_BASE_URL="invalid"):
            app = create_app(self.db_path, source)
        with TestClient(app) as client:
            receipt = self.post(client)
            result = client.get("/v1/jobs/" + receipt.json()["jobId"] + "/result")
            self.assertEqual(result.json()["recordCount"], 2)
        self.assertEqual(source.calls, 1)

    def test_import_when_url_is_empty_preserves_demo_source(self):
        with patch.dict(os.environ, AMD_HAPI_BASE_URL=""):
            app = create_app(self.db_path)
        with TestClient(app) as client:
            receipt = self.post(client)
            result = client.get("/v1/jobs/" + receipt.json()["jobId"] + "/result")
            self.assertEqual(result.status_code, 200)
            self.assertEqual(result.json()["recordCount"], 0)
            self.assertTrue(result.json()["provenance"]["source_metadata"]["synthetic"])

    def test_import_when_http_preparation_rejects_response_persists_only_failed_job(self):
        for status, code, error_status, mime, attempts in (
            (200, "intermagnet_invalid_response", 502, "text/plain", 1),
            (503, "intermagnet_unavailable", 503, "text/html", 2),
        ):
            with self.subTest(status=status):
                calls = []

                async def handler(request):
                    calls.append(request)
                    if status == 200:
                        return httpx.Response(status, headers={"Content-Type": mime},
                                              content=json.dumps(payload()).encode("utf-8"))
                    return httpx.Response(status, headers={"Content-Type": mime}, text="busy")

                source = HapiHttpSource(BASE_URL, transport=httpx.MockTransport(handler))
                app = create_app(self.db_path, source)
                with TestClient(app) as client:
                    key = f"failure-{status}"
                    receipt = self.post(client, key)
                    self.assert_failed(client, app, receipt, code, error_status)
                    self.assertEqual(self.post(client, key).json(), receipt.json())
                self.assertEqual(len(calls), attempts)

    def test_import_during_fetch_allows_other_writer_and_deduplicates_concurrent_post(self):
        started, release = threading.Event(), threading.Event()
        calls = []

        async def handler(request):
            calls.append(request)
            started.set()
            self.assertTrue(await anyio.to_thread.run_sync(release.wait, 8))
            return httpx.Response(200, json=payload())

        source = HapiHttpSource(BASE_URL, transport=httpx.MockTransport(handler), attempt_timeout=10)
        app = create_app(self.db_path, source)
        with TestClient(app) as client, ThreadPoolExecutor(max_workers=1) as pool:
            future = pool.submit(self.post, client)
            try:
                self.assertTrue(started.wait(5), "HTTP adapter did not start")
                connection = sqlite3.connect(self.db_path, timeout=0)
                try:
                    connection.execute("BEGIN IMMEDIATE")
                    connection.execute("CREATE TABLE audit_writer_probe (value INTEGER)")
                    connection.commit()
                finally:
                    connection.close()
                replay = self.post(client)
                self.assertEqual(replay.status_code, 201, replay.text)
                path = "/v1/jobs/" + replay.json()["jobId"]
                self.assertEqual(client.get(path).json()["status"], "Downloading")
            finally:
                release.set()
            receipt = future.result(timeout=6)
            self.assertEqual(receipt.json(), replay.json())
            self.assertEqual(client.get(path).json()["status"], "Completed")
            self.assertEqual(client.get(path + "/result").json()["recordCount"], 1)
            self.assertEqual(len(client.post("/v1/datasets/query", json={"datasetKind": "raw"})
                                 .json()["items"]), 1)
            self.assertEqual(len(app.state.jobs.all()), 1)
        self.assertEqual(len(calls), 1)

    def test_import_when_completion_write_fails_rolls_back_the_prepared_dataset(self):
        calls = []

        async def handler(request):
            calls.append(request)
            return httpx.Response(200, json=payload())

        source = HapiHttpSource(BASE_URL, transport=httpx.MockTransport(handler))
        app = create_app(self.db_path, source)
        save = app.state.jobs.save_state

        def fail_completion(job, previous):
            if job.state == JobState.COMPLETED:
                with app.state.db.transaction() as connection:
                    self.assertEqual(connection.execute("SELECT count(*) FROM datasets").fetchone()[0], 1)
                raise DomainError("storage_error", "test completion write failure")
            return save(job, previous)

        with TestClient(app) as client, patch.object(app.state.jobs, "save_state", side_effect=fail_completion):
            self.assert_failed(client, app, self.post(client), "storage_error", 500)
        self.assertEqual(len(calls), 1)

    def test_import_when_initial_write_fails_does_not_start_http_preparation(self):
        calls = []

        async def handler(request):
            calls.append(request)
            return httpx.Response(200, json=payload())

        source = HapiHttpSource(BASE_URL, transport=httpx.MockTransport(handler))
        app = create_app(self.db_path, source)
        with TestClient(app) as client:
            with app.state.db.transaction(write=True) as connection:
                connection.execute("""
                    CREATE TRIGGER fail_working_state BEFORE UPDATE ON jobs
                    WHEN NEW.state = 'Downloading'
                    BEGIN SELECT RAISE(ABORT, 'test'); END
                """)
            receipt = self.post(client)
            self.assert_failed(client, app, receipt, "internal_error", 500)
            self.assertEqual(self.post(client).json(), receipt.json())
        self.assertEqual(calls, [])
