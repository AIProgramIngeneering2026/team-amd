import tempfile
import unittest
from pathlib import Path

from fastapi.testclient import TestClient

from api.app import create_app
from tests.test_api import BODY
from tests.test_import_tool import FakeIntermagnetSource


class TestJobStartPersistence(unittest.TestCase):
    def test_job_when_sqlite_rejects_working_state_records_replayable_failure(self):
        with tempfile.TemporaryDirectory() as directory:
            source = FakeIntermagnetSource()
            app = create_app(Path(directory) / "db.sqlite3", source)
            headers = {"Idempotency-Key": "start-rejected"}

            with TestClient(app, raise_server_exceptions=False) as client:
                with app.state.db.transaction(write=True) as db:
                    db.execute(
                        """CREATE TRIGGER reject_job_start BEFORE UPDATE ON jobs
                           WHEN OLD.state = 'Created' AND NEW.state = 'Downloading'
                           BEGIN SELECT RAISE(ABORT, 'test rejected working state'); END"""
                    )

                receipt = client.post("/v1/jobs", json=BODY, headers=headers)
                repeated = client.post("/v1/jobs", json=BODY, headers=headers)
                job_path = f"/v1/jobs/{repeated.json()['jobId']}"
                status = client.get(job_path)
                result = client.get(f"{job_path}/result")

        self.assertEqual(receipt.status_code, 201, receipt.text)
        self.assertEqual(repeated.status_code, 201, repeated.text)
        self.assertEqual(receipt.json(), repeated.json())
        self.assertEqual(status.status_code, 200, status.text)
        self.assertEqual(status.json()["status"], "Failed")
        self.assertEqual(status.json()["error"]["code"], "internal_error")
        self.assertEqual(result.status_code, 500, result.text)
        self.assertEqual(result.json()["code"], "internal_error")
        self.assertEqual(source.calls, 0)
