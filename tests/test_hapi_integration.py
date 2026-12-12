import json
import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from fastapi.testclient import TestClient

from api.app import create_app
from api.hapi_http import HapiHttpSource
from core.intermagnet import HapiResponse
from tests.hapi_fake import HapiFake, HapiFakeReply


BODY = {
    "operation": "import",
    "parameters": {
        "observatoryId": "ARS",
        "publicationState": "quasi-def",
        "cadence": "PT1M",
        "components": "xyzf",
        "timeRange": {
            "start": "2025-01-25T05:00:00+05:00",
            "stop": "2025-01-25T00:02:00Z",
        },
    },
}
TIMES = ("2025-01-25T00:00:00.000Z", "2025-01-25T00:01:00.000Z")
SCALAR_ROWS = [[TIMES[0], 20100.0, 3100.0, 49900.0, 53800.0],
               [TIMES[1], 20101.0, 3101.0, 49901.0, 53801.0]]
JSON_HEADERS = {"Content-Type": "application/json; charset=utf-8"}
BGS_JSON = Path(__file__).with_name("fixtures") / "hapi" / "bgs-response.json"


def scalar_payload(records):
    return {
        "HAPI": "3.1",
        "status": {"code": 1200, "message": "OK"},
        "format": "json",
        "startDate": "2025-01-01T00:00:00.000Z",
        "stopDate": "2025-02-01T00:00:00.000Z",
        "parameters": [
            {"name": "Time", "type": "isotime", "units": "UTC", "length": 24, "fill": None},
            *({"name": name, "type": "double", "units": "nT", "fill": "99999.0"}
              for name in ("X", "Y", "Z", "F")),
        ],
        "data": records,
    }


def json_reply(payload, **controls):
    return HapiFakeReply(200, JSON_HEADERS, json.dumps(payload).encode("utf-8"), **controls)


def post_import(client, key="hapi-loopback"):
    return client.post("/v1/jobs", json=BODY, headers={"Idempotency-Key": key})


def dataset_count(app):
    with app.state.db.transaction() as connection:
        return connection.execute("SELECT count(*) FROM datasets").fetchone()[0]


class TestHapiIntegration(unittest.TestCase):
    def test_missing_component_in_second_row_fails_atomically_without_replay(self):
        malformed = scalar_payload([SCALAR_ROWS[0], SCALAR_ROWS[1][:-1]])
        replies = (json_reply(malformed), json_reply(scalar_payload(SCALAR_ROWS)))
        with tempfile.TemporaryDirectory() as directory, HapiFake(replies) as fake:
            app = create_app(Path(directory) / "import.sqlite3", HapiHttpSource(fake.base_url))
            with TestClient(app) as client:
                receipt = post_import(client, "missing-component")
                self.assertEqual(receipt.status_code, 201, receipt.text)
                self.assertEqual(receipt.json()["status"], "Created")
                path = "/v1/jobs/" + receipt.json()["jobId"]
                job = client.get(path)
                result = client.get(path + "/result")
                visible = client.post("/v1/datasets/query", json={"datasetKind": "raw"})
                replay = post_import(client, "missing-component")
                self.assertEqual(job.status_code, 200, job.text)
                self.assertEqual(visible.status_code, 200, visible.text)
                self.assertEqual(replay.status_code, 201, replay.text)
                self.assertEqual(replay.json(), receipt.json())
                self.assertEqual(dataset_count(app), len(visible.json()["items"]))
                self.assertEqual([request.method for request in fake.requests], ["GET"])
                observed = (
                    job.json()["status"],
                    result.status_code,
                    result.json().get("code"),
                    dataset_count(app),
                )
                self.assertEqual(observed, ("Failed", 502, "intermagnet_invalid_response", 0))
                self.assertNotIn("datasetId", job.json())

    def run_http_import(self, reply, *, error=None, expected_records=None, expected_body=None):
        with tempfile.TemporaryDirectory() as directory, HapiFake((reply,)) as fake:
            with patch.dict(os.environ, AMD_HAPI_BASE_URL=fake.base_url):
                app = create_app(Path(directory) / "import.sqlite3")
            with TestClient(app) as client:
                receipt = post_import(client)
                self.assertEqual(receipt.status_code, 201, receipt.text)
                self.assertEqual(receipt.json()["status"], "Created")
                path = "/v1/jobs/" + receipt.json()["jobId"]
                job = client.get(path)
                self.assertEqual(job.status_code, 200, job.text)
                result = client.get(path + "/result")
                if error is not None:
                    self.assertEqual(job.json()["status"], "Failed")
                    self.assertEqual(result.status_code, 502, result.text)
                    self.assertEqual(result.json()["code"], error)
                    self.assertEqual(dataset_count(app), 0)
                else:
                    self.assertEqual(job.json()["status"], "Completed")
                    self.assertEqual(result.status_code, 200, result.text)
                    dataset = result.json()
                    self.assertEqual(dataset["recordCount"], len(expected_records))
                    self.assertEqual(dataset["content"]["records"], expected_records)
                    if expected_body is not None:
                        self.assertEqual(dataset["content"]["raw_body"], expected_body)
                    self.assertEqual(dataset_count(app), 1)

            self.assertEqual(len(fake.requests), 1)
            (request,) = fake.requests
            self.assertEqual((request.method, request.path), ("GET", "/hapi/data"))
            self.assertEqual(dict(request.query), {
                "dataset": ("ars/quasi-def/PT1M/xyzf",),
                "start": ("2025-01-25T00:00:00Z",),
                "stop": ("2025-01-25T00:02:00Z",),
                "format": ("json",),
                "include": ("header",),
            })
            self.assertEqual(request.headers["accept"], "application/json")
            self.assertEqual(request.headers["accept-encoding"], "identity")

    def test_real_bgs_shape_preserves_nested_xyz_and_raw_body(self):
        raw = BGS_JSON.read_bytes()
        payload = json.loads(raw)
        self.run_http_import(
            HapiFakeReply(200, JSON_HEADERS, raw),
            expected_records=[
                ["2025-01-25T00:00Z", [15400.5, 3867.23, 54676.18], 56935.2071],
                ["2025-01-25T00:01Z", [15400.6, 3867.17, 54676.42], 56935.4105],
            ],
            expected_body=raw.decode("utf-8"),
        )
        self.assertEqual(payload["parameters"][1]["size"], [3])

    def test_bgs_shape_mismatch_leaves_no_dataset(self):
        raw = BGS_JSON.read_bytes()
        cases = {
            "missing F": lambda row: row.pop(),
            "extra field": lambda row: row.append(1),
            "short XYZ": lambda row: row[1].pop(),
            "long XYZ": lambda row: row[1].append(1),
            "scalar XYZ": lambda row: row.__setitem__(1, 42),
            "nested component": lambda row: row[1].__setitem__(0, [1]),
            "array F": lambda row: row.__setitem__(2, [1]),
            "object F": lambda row: row.__setitem__(2, {"value": 1}),
        }
        for name, alter in cases.items():
            with self.subTest(case=name):
                payload = json.loads(raw)
                alter(payload["data"][1])
                self.run_http_import(json_reply(payload), error="intermagnet_invalid_response")

    def test_declared_multidimensional_shape_is_matched_at_each_level(self):
        payload = json.loads(BGS_JSON.read_bytes())
        payload["parameters"][1]["size"] = [2, 3]
        payload["parameters"][1]["units"] = "nT"
        payload["parameters"][1].pop("vectorComponents")
        payload["data"] = [[TIMES[0], [[1, 2, 3], [4, 5, 6]], 7]]
        self.run_http_import(json_reply(payload), expected_records=payload["data"])
        payload["data"][0][1] = [[1, 2, 3], [4, 5]]
        self.run_http_import(json_reply(payload), error="intermagnet_invalid_response")

    def test_malformed_dimensions_are_rejected_even_for_empty_rows(self):
        for size in (None, [], 3, [0], [-1], [True], ["3"], [3.0]):
            with self.subTest(size=size):
                payload = json.loads(BGS_JSON.read_bytes())
                payload["data"] = []
                payload["parameters"][1]["size"] = size
                self.run_http_import(json_reply(payload), error="intermagnet_invalid_response")

    def test_scalar_records_fill_values_and_empty_hapi_success_are_retained(self):
        self.run_http_import(json_reply(scalar_payload(SCALAR_ROWS)), expected_records=SCALAR_ROWS)
        payload = json.loads(BGS_JSON.read_bytes())
        time = payload["data"][0][0]
        payload["data"] = [[time, [99999.0] * 3, 99999.0]]
        self.run_http_import(json_reply(payload), expected_records=payload["data"])
        for code in (1200, 1201):
            with self.subTest(hapi_status=code):
                payload["status"]["code"] = code
                payload["data"] = []
                self.run_http_import(json_reply(payload), expected_records=[])

    def test_http_contract_errors_are_exercised_over_the_same_fake(self):
        raw = json.dumps(scalar_payload(SCALAR_ROWS)).encode("utf-8")
        for reply in (
            HapiFakeReply(200, {"Content-Type": "text/plain"}, raw),
            HapiFakeReply(206, JSON_HEADERS, raw),
            HapiFakeReply(200, JSON_HEADERS, b"{"),
        ):
            with self.subTest(status=reply.status, headers=dict(reply.headers), length=len(reply.body)):
                self.run_http_import(reply, error="intermagnet_invalid_response")

    def test_waiting_for_headers_allows_another_writer_and_coalesces_concurrent_post(self):
        release = threading.Event()
        replies = (json_reply(scalar_payload(SCALAR_ROWS), before_headers=release),)
        with tempfile.TemporaryDirectory() as directory, HapiFake(replies) as fake:
            db_path = Path(directory) / "import.sqlite3"
            app = create_app(db_path, HapiHttpSource(fake.base_url, attempt_timeout=10))
            with TestClient(app) as client, ThreadPoolExecutor(max_workers=1) as pool:
                pending = pool.submit(post_import, client)
                try:
                    self.assertTrue(fake.wait_for_requests(1), "Upstream GET did not arrive")
                    replay = post_import(client)
                    self.assertEqual(replay.status_code, 201, replay.text)
                    path = "/v1/jobs/" + replay.json()["jobId"]
                    self.assertEqual(client.get(path).json()["status"], "Downloading")
                    connection = sqlite3.connect(db_path, timeout=0)
                    try:
                        connection.execute("BEGIN IMMEDIATE")
                        connection.execute("CREATE TABLE writer_probe (value INTEGER)")
                        connection.commit()
                    finally:
                        connection.close()
                finally:
                    release.set()
                self.assertEqual(pending.result(timeout=5).json(), replay.json())
                self.assertEqual(client.get(path).json()["status"], "Completed")
                self.assertEqual(client.get(path + "/result").json()["recordCount"], 2)
                self.assertEqual(dataset_count(app), 1)
                self.assertEqual([request.method for request in fake.requests], ["GET"])

    def test_legacy_sources_keep_optional_parameter_metadata(self):
        records = [[TIMES[0], [1, 2], 3]]
        body = json.dumps({"status": {"code": 1200}, "data": records})

        class LegacySource:
            def fetch(self, parameters):
                return HapiResponse("legacy/ars", 1200, metadata, body)

        for metadata in (
            {"synthetic": True},
            {"parameters": []},
            {"parameters": [{"name": "Time"}, {"name": "XYZ"}, {"name": "F"}]},
            {"parameters": [{"name": "Time"}, {"name": "XYZ"}]},
        ):
            with self.subTest(metadata=metadata), tempfile.TemporaryDirectory() as directory:
                app = create_app(Path(directory) / "import.sqlite3", LegacySource())
                with TestClient(app) as client:
                    receipt = post_import(client)
                    self.assertEqual(receipt.status_code, 201, receipt.text)
                    result = client.get(f"/v1/jobs/{receipt.json()['jobId']}/result")
                    if len(metadata.get("parameters", [])) == 2:
                        self.assertEqual(result.status_code, 502, result.text)
                        self.assertEqual(result.json()["code"], "intermagnet_invalid_response")
                        self.assertEqual(dataset_count(app), 0)
                    else:
                        self.assertEqual(result.status_code, 200, result.text)
                        self.assertEqual(result.json()["content"]["records"], records)
                        self.assertEqual(dataset_count(app), 1)
