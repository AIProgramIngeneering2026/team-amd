import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch

import anyio
from fastapi.testclient import TestClient

from api.app import create_app


class TestReadiness(unittest.TestCase):
    def test_readiness_uses_database_and_recovers_with_same_application(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "database.sqlite3"
            saved = path.with_suffix(".saved")
            app = create_app(path)
            with TestClient(app) as client:
                self.assertEqual(client.get("/health/live").json(), {"ok": True})
                self.assertEqual(client.get("/health/ready").status_code, 200)
                path.rename(saved)
                try:
                    self.assertEqual(client.get("/health").status_code, 200)
                    self.assertEqual(client.get("/health/live").status_code, 200)
                    response = client.get("/health/ready")
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json()["code"], "database_unavailable")
                    self.assertFalse(path.exists(), "Probe must not create a missing SQLite file")
                finally:
                    saved.rename(path)
                self.assertEqual(client.get("/health/ready").status_code, 200)

    def test_readiness_times_out_but_liveness_never_invokes_database(self):
        cancelled = []

        async def stall():
            try:
                await anyio.sleep_forever()
            finally:
                cancelled.append(True)

        with tempfile.TemporaryDirectory() as directory:
            app = create_app(Path(directory) / "database.sqlite3")
            with TestClient(app) as client, patch.object(app.state.db, "check_ready", stall):
                with patch("api.app.READINESS_TIMEOUT", 0.05):
                    self.assertEqual(client.get("/health/live").status_code, 200)
                    self.assertEqual(client.get("/health").status_code, 200)
                    self.assertEqual(cancelled, [])
                    response = client.get("/health/ready")
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json()["code"], "database_unavailable")
                    self.assertEqual(cancelled, [True])
            with TestClient(app) as client:
                self.assertEqual(client.get("/health/ready").status_code, 200)
