"""Implementation checks for P8. Expanded fault/concurrency acceptance is P8.5."""
import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from uuid import uuid4
from unittest.mock import patch

from fastapi.testclient import TestClient

from api.app import create_app
from api.source import DemoSource
from core.job import JobKind
from tests.test_api import BODY
from tests.test_import_tool import FakeIntermagnetSource


def post_job(client, key='p8', body=BODY):
    response = client.post('/v1/jobs', json=body, headers={'Idempotency-Key': key})
    assert response.status_code == 201, response.text
    return '/v1/jobs/' + response.json()['jobId']


def decision_path(job_path, proposal):
    return job_path + '/analysis/' + proposal['proposalId'] + '/decision'


class AgentChecks:
    def test_success_decision_and_restart(self):
        source = FakeIntermagnetSource()
        app = self.app(source)
        tool = app.state.agent.tool
        with TestClient(app) as client, patch.object(tool, 'execute', wraps=tool.execute) as run:
            job = post_job(client)
            original = client.get(job).json()
            result = client.get(job + '/result').json()
            self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
            self.assertEqual(run.call_count, 0)
            proposal = client.post(job + '/analysis').json()['proposal']
            self.assertEqual(proposal['action'], 'review_processing')
            self.assertEqual(proposal['evidence'], [{'field': 'recordCount', 'value': 2}])
            self.assertIsNone(proposal['decision'])
            self.assertEqual(client.post(job + '/analysis').json()['proposal'], proposal)
            self.assertEqual(run.call_count, 1)
            context = run.call_args.args[0]
            self.assertEqual(set(context), {'jobId', 'operation', 'status', 'datasetId', 'recordCount'})
            path = decision_path(job, proposal)
            body = {'choice': 'accept', 'comment': ' Reviewed. '}
            response = client.post(path, json=body)
            self.assertEqual(response.status_code, 200, response.text)
            saved = response.json()
            self.assertEqual(saved['proposal']['status'], 'Accepted')
            self.assertEqual(saved['proposal']['decision']['comment'], body['comment'])
            self.assertEqual(client.post(path, json=body).json(), saved)
            self.assertEqual(client.post(path, json=dict(body, comment='Other')).status_code, 409)
            self.assertEqual(client.get(job).json(), original)
            self.assertEqual(client.get(job + '/result').json(), result)
            self.assertEqual(source.calls, 1)
        with TestClient(self.app(source)) as client:
            self.assertEqual(client.get(job + '/analysis').json(), saved)
            self.assertEqual(client.post(path, json=body).json(), saved)
            self.assertEqual(client.get(job).json(), original)
            self.assertEqual(client.get(job + '/result').json(), result)
            self.assertEqual(source.calls, 1)

    def test_failed_context_and_rejection(self):
        source = FakeIntermagnetSource(unavailable=True)
        app = self.app(source)
        tool = app.state.agent.tool
        with TestClient(app) as client, patch.object(tool, 'execute', wraps=tool.execute) as run:
            job = post_job(client)
            original = client.get(job).json()
            failure = client.get(job + '/result')
            source_calls = source.calls
            self.assertGreater(source_calls, 0)
            self.assertEqual(original['status'], 'Failed')
            proposal = client.post(job + '/analysis').json()['proposal']
            self.assertEqual(proposal['action'], 'manual_review')
            self.assertEqual(set(run.call_args.args[0]), {'jobId', 'operation', 'status', 'errorCode'})
            response = client.post(decision_path(job, proposal), json={'choice': 'reject', 'comment': 'Manual check'})
            self.assertEqual(response.status_code, 200)
            self.assertEqual(response.json()['proposal']['status'], 'Rejected')
            self.assertEqual(client.get(job).json(), original)
            self.assertEqual(client.get(job + '/result').json(), failure.json())
            self.assertEqual(source.calls, source_calls)

    def test_empty_import_and_invalid_decision(self):
        with TestClient(self.app(DemoSource())) as client:
            job = post_job(client)
            proposal = client.post(job + '/analysis').json()['proposal']
            self.assertEqual(proposal['action'], 'review_import_parameters')
            self.assertEqual(proposal['evidence'], [{'field': 'recordCount', 'value': 0}])
            path = decision_path(job, proposal)
            for body in ({'choice': 'accept', 'comment': '   '},
                         {'choice': 'accept', 'comment': 'x\x00y'},
                         {'choice': 'accept', 'comment': 'ok', 'decidedAt': 'fake'}):
                self.assertEqual(client.post(path, json=body).status_code, 422)
            self.assertIsNone(client.get(job + '/analysis').json()['proposal']['decision'])

    def test_guards_and_wrong_proposal(self):
        app = self.app(FakeIntermagnetSource())
        tool = app.state.agent.tool
        with TestClient(app) as client, patch.object(tool, 'execute', wraps=tool.execute) as run:
            self.assertEqual(client.post('/v1/jobs/unknown/analysis').status_code, 404)
            active, _ = app.state.jobs.get_or_create('import', 'active', {}, JobKind.IMPORT)
            self.assertEqual(client.post('/v1/jobs/' + active.id + '/analysis').status_code, 409)
            job = post_job(client)
            self.assertEqual(client.post(job + '/analysis', json={'recordCount': 99}).status_code, 422)
            self.assertEqual(client.post(job + '/analysis/missing/decision',
                                         json={'choice': 'accept', 'comment': 'x'}).status_code, 404)
            dataset = client.get(job + '/result').json()['datasetId']
            processed = post_job(client, 'process', {'operation': 'process', 'parameters': {
                'rawDatasetId': dataset, 'methodId': 'count_records', 'parameters': {},
            }})
            self.assertEqual(client.post(processed + '/analysis').status_code, 422)
            self.assertEqual(run.call_count, 0)
            proposal = client.post(job + '/analysis').json()['proposal']
            other = post_job(client, 'other')
            self.assertEqual(client.post(decision_path(other, proposal),
                                         json={'choice': 'accept', 'comment': 'x'}).status_code, 404)
            self.assertIsNone(client.get(job + '/analysis').json()['proposal']['decision'])

    def test_bad_evidence_no_proposal_and_retry(self):
        app = self.app(FakeIntermagnetSource())
        tool = app.state.agent.tool
        original = tool.execute

        def invalid(parameters, job_id=None):
            correct = original(parameters, job_id)
            correct.data['evidence'][0]['value'] = '2'
            parameters['recordCount'] = '2'  # Must not mutate trusted context.
            return correct

        with TestClient(app) as client:
            job = post_job(client)
            with patch.object(tool, 'execute', side_effect=invalid):
                response = client.post(job + '/analysis')
                self.assertEqual(response.status_code, 502)
                self.assertEqual(response.json()['code'], 'agent_invalid_response')
            self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
            self.assertEqual(client.post(job + '/analysis').status_code, 200)

    def test_concurrent_proposal_and_decisions(self):
        app = self.app(FakeIntermagnetSource())
        tool = app.state.agent.tool
        original = tool.execute
        barrier = threading.Barrier(2, timeout=5)

        def simultaneous(parameters, job_id=None):
            barrier.wait()
            return original(parameters, job_id)

        with TestClient(app) as client, ThreadPoolExecutor(max_workers=2) as pool:
            job = post_job(client)
            with patch('api.agent_service.AGENT_TIMEOUT', 10), patch.object(tool, 'execute', side_effect=simultaneous):
                results = list(pool.map(lambda _: client.post(job + '/analysis'), range(2)))
            self.assertEqual([r.status_code for r in results], [200, 200])
            self.assertEqual(results[0].json(), results[1].json())
            path = decision_path(job, results[0].json()['proposal'])
            barrier = threading.Barrier(2, timeout=5)

            def decide(choice):
                barrier.wait()
                return client.post(path, json={'choice': choice, 'comment': 'Reviewed'})

            decisions = list(pool.map(decide, ['accept', 'reject']))
            self.assertEqual(sorted(r.status_code for r in decisions), [200, 409])
            winner = next(r.json() for r in decisions if r.status_code == 200)
            self.assertEqual(client.get(job + '/analysis').json(), winner)
            with app.state.db.transaction() as con:
                self.assertEqual(con.execute('SELECT count(*) AS n FROM agent_proposals').fetchone()['n'], 1)


class TestAgentSQLite(AgentChecks, unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.path = Path(temp.name) / 'p8.sqlite3'

    def app(self, source):
        return create_app(self.path, source, background_jobs=False)

    def test_timeout_late_reply_is_not_saved(self):
        app = self.app(FakeIntermagnetSource())
        tool = app.state.agent.tool
        original = tool.execute
        release, exited = threading.Event(), threading.Event()

        def slow(parameters, job_id=None):
            try:
                release.wait(5)
                return original(parameters, job_id)
            finally:
                exited.set()

        with TestClient(app) as client:
            job = post_job(client)
            try:
                with patch('api.agent_service.AGENT_TIMEOUT', 0.05), patch.object(tool, 'execute', side_effect=slow):
                    response = client.post(job + '/analysis')
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json()['code'], 'agent_timeout')
                    self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
            finally:
                release.set()
            self.assertTrue(exited.wait(2))
            self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
            self.assertEqual(client.post(job + '/analysis').status_code, 200)

    def test_upgrade_v1_preserves_existing_job(self):
        migrations = Path(__file__).resolve().parents[1] / 'storage' / 'migrations'
        with patch('storage.database.Path') as path_class:
            path_class.return_value.with_name.return_value.glob.return_value = [migrations / '001_initial.sql']
            with TestClient(self.app(FakeIntermagnetSource())) as old:
                job = post_job(old)
                status = old.get(job).json()
                result = old.get(job + '/result').json()
        with sqlite3.connect(self.path) as con:
            self.assertEqual(con.execute('SELECT version FROM schema_migrations').fetchall(), [(1,)])
        source = FakeIntermagnetSource()
        with TestClient(self.app(source)) as client:
            self.assertEqual(client.get(job).json(), status)
            self.assertEqual(client.get(job + '/result').json(), result)
            self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
            self.assertEqual(client.post(job + '/analysis').status_code, 200)
            self.assertEqual(source.calls, 0)


@unittest.skipUnless(os.environ.get('AMD_TEST_POSTGRES_DSN'), 'AMD_TEST_POSTGRES_DSN is required')
class TestAgentPostgres(AgentChecks, unittest.TestCase):
    def setUp(self):
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo
        root = os.environ['AMD_TEST_POSTGRES_DSN']
        schema = 'p8_' + uuid4().hex

        def cleanup():
            with psycopg.connect(root, autocommit=True) as con:
                con.execute(sql.SQL('DROP SCHEMA IF EXISTS {} CASCADE').format(sql.Identifier(schema)))

        with psycopg.connect(root, autocommit=True) as con:
            con.execute(sql.SQL('CREATE SCHEMA {}').format(sql.Identifier(schema)))
        self.addCleanup(cleanup)
        self.dsn = make_conninfo(root, options=f'-c search_path={schema}')

    def app(self, source):
        return create_app(source=source, database_url=self.dsn, background_jobs=False)
