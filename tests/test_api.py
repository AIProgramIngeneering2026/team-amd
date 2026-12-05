import copy
import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from fastapi.testclient import TestClient
from api.app import create_app
from core.job import JobKind
from tests.test_import_tool import FakeIntermagnetSource

BODY = {'operation':'import','parameters':{'observatoryId':'ARS','publicationState':'adjusted',
        'cadence':'PT1M','components':'xyzf','timeRange':{'start':'2026-09-30T00:00:00Z','stop':'2026-10-01T00:00:00Z'}}}


class TestP4API(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path = Path(self.temp.name)/'test.sqlite3'
        self.source = FakeIntermagnetSource()
        self.app = create_app(self.path,self.source)
        self.client = self.enterContext(TestClient(self.app, raise_server_exceptions=False)) if hasattr(self,'enterContext') else self._client()

    def _client(self):
        client = TestClient(self.app, raise_server_exceptions=False)
        client.__enter__()
        self.addCleanup(client.__exit__,None,None,None)
        return client

    def post(self, body=None, key='k1'):
        return self.client.post('/v1/jobs',json=BODY if body is None else body,
                                headers={'Idempotency-Key':key} if key is not None else {})

    def assert_error(self, response, status, code=None):
        self.assertEqual(response.status_code,status,response.text)
        data=response.json()
        self.assertEqual(set(data),{'ok','code','message','details'})
        self.assertIs(data['ok'],False)
        self.assertIsInstance(data['details'],dict)
        if code:
            self.assertEqual(data['code'],code)
        self.assertNotIn('Traceback',response.text)

    def test_full_api_workflow(self):
        r=self.post(); self.assertEqual(r.status_code,201,r.text)
        self.assertEqual(r.json()['status'],'Created')
        job=r.json()['jobId']; status=self.client.get('/v1/jobs/'+job).json()
        self.assertEqual(status['status'],'Completed')
        result=self.client.get('/v1/jobs/'+job+'/result')
        self.assertEqual(result.status_code,200,result.text)
        self.assertEqual(result.json()['recordCount'],2)
        dataset=result.json()['datasetId']
        r=self.post({'operation':'process','parameters':{'rawDatasetId':dataset,'methodId':'count_records','parameters':{}}},'p1')
        self.assertEqual(r.status_code,201,r.text)
        self.assertEqual(r.json()['kind'],'processing')
        processed=self.client.get('/v1/jobs/'+r.json()['jobId']+'/result').json()
        self.assertEqual(processed['sourceRawDatasetId'],dataset)
        self.assertEqual(processed['content']['records'],[{'source_record_count':2}])
        page=self.client.post('/v1/datasets/query',json={'datasetKind':'processed'}).json()
        self.assertEqual(len(page['items']),1)

    def test_missing_key(self):
        self.assert_error(self.post(key=None),422,'invalid_parameters')

    def test_unknown_job(self):
        self.assert_error(self.client.get('/v1/jobs/missing'),404,'job_not_found')

    def test_unknown_operation(self):
        self.assert_error(self.post({'operation':'invalid','parameters':{}}),422,'unknown_operation')

    def test_n41_client_cannot_set_state(self):
        body=copy.deepcopy(BODY); body['status']='Completed'
        self.assert_error(self.post(body),422)
        job=self.post().json()['jobId']
        self.assert_error(self.client.patch('/v1/jobs/'+job,json={'status':'Failed'}),405)
        self.assertEqual(self.client.get('/v1/jobs/'+job).json()['status'],'Completed')

    def test_n43_limit(self):
        for limit in (1001,0,-1,True,'100'):
            with self.subTest(limit=limit):
                self.assert_error(self.client.post('/v1/datasets/query',json={'datasetKind':'raw','limit':limit}),422)
        self.assertEqual(self.client.post('/v1/datasets/query',json={'datasetKind':'raw','limit':1000}).status_code,200)

    def test_n45_invalid_range(self):
        body=copy.deepcopy(BODY); body['parameters']['timeRange']['stop']='2026-09-29T00:00:00Z'
        self.assert_error(self.post(body),422,'invalid_import_request')
        self.assertEqual(len(self.app.state.jobs.all()),0)

    def test_n47_n48_concurrent_replay(self):
        with ThreadPoolExecutor(max_workers=4) as pool:
            responses=list(pool.map(lambda _:self.post(),range(4)))
        self.assertTrue(all(r.status_code==201 for r in responses),[r.text for r in responses])
        self.assertTrue(all(r.json()==responses[0].json() for r in responses))
        self.assertEqual(len(self.app.state.jobs.all()),1)
        self.assertEqual(len(self.app.state.datasets.all()),1)
        self.assertEqual(self.source.calls,1)

    def test_n49_key_conflict(self):
        self.assertEqual(self.post().status_code,201)
        body=copy.deepcopy(BODY); body['parameters']['observatoryId']='KAK'
        self.assert_error(self.post(body),422,'idempotency_conflict')
        self.assertEqual(self.source.calls,1)

    def test_create_job_when_request_is_repeated_returns_original_receipt(self):
        first = self.post()
        repeated = self.post(copy.deepcopy(BODY))
        jobs = self.app.state.jobs.all()
        datasets = self.app.state.datasets.all()

        self.assertEqual(first.status_code, 201, first.text)
        self.assertEqual(repeated.status_code, 201, repeated.text)
        self.assertEqual(repeated.json(), first.json())
        self.assertEqual(first.json()["status"], "Created")
        self.assertEqual([job.id for job in jobs], [first.json()["jobId"]])
        self.assertEqual([dataset.job_id for dataset in datasets], [first.json()["jobId"]])
        self.assertEqual(self.source.calls, 1)

    def test_job_result_when_job_is_still_running_returns_conflict(self):
        jobs = self.app.state.jobs
        job, _ = jobs.get_or_create("import", "running", {}, JobKind.IMPORT)
        previous = job.state
        job.start()
        jobs.save_state(job, previous)

        status = self.client.get(f"/v1/jobs/{job.id}")
        result = self.client.get(f"/v1/jobs/{job.id}/result")

        self.assertEqual(status.status_code, 200, status.text)
        self.assertEqual(status.json()["status"], "Downloading")
        self.assert_error(result, 409, "result_not_ready")

    def test_job_when_source_fails_exposes_the_documented_error(self):
        cases = (
            ("malformed", 502, "intermagnet_invalid_response", 1),
            ("unavailable", 503, "intermagnet_unavailable", 2),
        )
        for mode, status_code, error_code, attempts in cases:
            with self.subTest(mode=mode):
                self.source.malformed = mode == "malformed"
                self.source.unavailable = mode == "unavailable"
                previous_calls = self.source.calls

                receipt = self.post(key=mode)
                job_path = f"/v1/jobs/{receipt.json()['jobId']}"
                status = self.client.get(job_path)
                result = self.client.get(f"{job_path}/result")

                self.assertEqual(receipt.status_code, 201, receipt.text)
                self.assertEqual(status.status_code, 200, status.text)
                self.assertEqual(status.json()["status"], "Failed")
                self.assertEqual(status.json()["error"]["code"], error_code)
                self.assert_error(result, status_code, error_code)
                self.assertEqual(self.source.calls - previous_calls, attempts)
                self.assertEqual(self.app.state.datasets.all(), [])

    def test_dataset_query_when_id_matches_returns_saved_content(self):
        receipt = self.post()
        result = self.client.get(f"/v1/jobs/{receipt.json()['jobId']}/result")
        dataset_id = result.json()["datasetId"]

        detail = self.client.post(
            "/v1/datasets/query", json={"datasetKind": "raw", "datasetId": dataset_id}
        )
        wrong_kind = self.client.post(
            "/v1/datasets/query", json={"datasetKind": "processed", "datasetId": dataset_id}
        )

        self.assertEqual(detail.status_code, 200, detail.text)
        self.assertEqual(detail.json(), result.json())
        self.assertEqual(detail.json()["recordCount"], 2)
        self.assert_error(wrong_kind, 404, "dataset_not_found")

    def test_bad_json_and_not_found(self):
        self.assert_error(self.client.post('/v1/jobs',content='{',headers={'Content-Type':'application/json','Idempotency-Key':'k'}),422)
        self.assert_error(self.client.get('/v0/jobs'),404,'not_found')

    def test_failed_job_and_safe_error(self):
        from core.errors import DomainError
        def fail(*args,**kwargs):
            raise DomainError('storage_error','SELECT secret FROM /private/file',{'field':'/private/file'})
        self.source.fetch=fail
        r=self.post(); self.assertEqual(r.status_code,201)
        job=r.json()['jobId']; status=self.client.get('/v1/jobs/'+job)
        self.assertEqual(status.json()['status'],'Failed')
        result=self.client.get('/v1/jobs/'+job+'/result')
        self.assert_error(result,500)
        self.assertNotIn('SELECT secret',status.text+result.text)
        self.assertNotIn('/private/file',status.text+result.text)

    def test_openapi_matches_code(self):
        path=Path(__file__).resolve().parents[1]/'docs/api/openapi.json'
        self.assertEqual(json.loads(path.read_text(encoding='utf-8')),self.client.get('/openapi.json').json())
