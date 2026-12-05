import asyncio
import socket
import tempfile
import unittest
from pathlib import Path

import httpx
import uvicorn

from api.app import create_app
from tests.test_api import BODY
from tests.test_import_tool import FakeIntermagnetSource


async def wait_for_server(server, task):
    while not server.started:
        if task.done():
            await task
            raise RuntimeError("Uvicorn exited before starting")
        await asyncio.sleep(0.01)


class TestLiveHTTP(unittest.IsolatedAsyncioTestCase):
    async def test_service_over_http_imports_processes_and_returns_the_result(self):
        with tempfile.TemporaryDirectory() as directory, socket.socket() as listener:
            app = create_app(Path(directory) / "e2e.sqlite3", FakeIntermagnetSource())
            listener.bind(("127.0.0.1", 0))
            port = listener.getsockname()[1]
            config = uvicorn.Config(app, lifespan="on", access_log=False, log_config=None)
            server = uvicorn.Server(config)
            task = asyncio.create_task(server.serve(sockets=[listener]))

            try:
                await asyncio.wait_for(wait_for_server(server, task), timeout=10)
                async with httpx.AsyncClient(
                    base_url=f"http://127.0.0.1:{port}", timeout=5, trust_env=False
                ) as client:
                    health = await client.get("/health")
                    imported = await client.post(
                        "/v1/jobs", json=BODY, headers={"Idempotency-Key": "e2e-import"}
                    )
                    self.assertEqual(imported.status_code, 201, imported.text)
                    import_job_path = f"/v1/jobs/{imported.json()['jobId']}"
                    import_status = await client.get(import_job_path)
                    raw = await client.get(f"{import_job_path}/result")
                    self.assertEqual(raw.status_code, 200, raw.text)
                    raw_id = raw.json()["datasetId"]
                    processed = await client.post(
                        "/v1/jobs",
                        json={
                            "operation": "process",
                            "parameters": {
                                "rawDatasetId": raw_id,
                                "methodId": "count_records",
                                "parameters": {},
                            },
                        },
                        headers={"Idempotency-Key": "e2e-process"},
                    )
                    self.assertEqual(processed.status_code, 201, processed.text)
                    process_job_path = f"/v1/jobs/{processed.json()['jobId']}"
                    process_status = await client.get(process_job_path)
                    result = await client.get(f"{process_job_path}/result")
            finally:
                server.should_exit = True
                await asyncio.wait_for(task, timeout=10)

        self.assertEqual(health.status_code, 200, health.text)
        self.assertEqual(health.json(), {"ok": True})
        self.assertEqual(import_status.status_code, 200, import_status.text)
        self.assertEqual(import_status.json()["status"], "Completed")
        self.assertEqual(import_status.json()["datasetId"], raw_id)
        self.assertEqual(process_status.status_code, 200, process_status.text)
        self.assertEqual(process_status.json()["status"], "Completed")
        self.assertEqual(result.status_code, 200, result.text)
        self.assertEqual(result.json()["datasetId"], process_status.json()["datasetId"])
        self.assertEqual(result.json()["sourceRawDatasetId"], raw_id)
        self.assertEqual(raw.json()["recordCount"], 2)
        self.assertEqual(result.json()["content"]["records"], [{"source_record_count": 2}])
