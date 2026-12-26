"""P8 acceptance: HTTP outcomes, durable state, isolation and safe correlation."""
import json
import os
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

import httpx
from fastapi.testclient import TestClient

from api.app import create_app
from api.hapi_http import HapiHttpSource
from core.contracts import ToolResult
from core.job import JobKind
from tests import test_p8_agent as support
from tests.test_hapi_integration import BODY, SCALAR_ROWS, json_reply, scalar_payload
from tests.hapi_fake import HapiFake, HapiFakeReply
from tests.test_import_tool import FakeIntermagnetSource


SECRET = 'p8-test-private-sentinel-914c'
HEADER = 'X-Correlation-ID'


def events(capture):
    return [json.loads(record.getMessage()) for record in capture.records]


def count_proposals(app):
    with app.state.db.transaction() as con:
        return con.execute('SELECT count(*) AS n FROM agent_proposals').fetchone()['n']


def old_snapshot(app):
    with app.state.db.transaction() as con:
        return {table: [dict(row) for row in con.execute('SELECT * FROM ' + table + ' ORDER BY 1')]
                for table in ('jobs', 'datasets', 'idempotency_keys')}


class AcceptanceChecks:
    def test_untrusted_response_matrix_rejects_and_allows_retry(self):
        source = FakeIntermagnetSource()
        app = self.app(source)
        tool = app.state.agent.tool
        original = tool.execute
        cases = [
            ('unknown_action', {'action': 'run_shell'}),
            ('wrong_allowed_action', {'action': 'manual_review'}),
            ('fabricated_fact', {'evidence': [{'field': 'recordCount', 'value': 99}]}),
            ('wrong_type', {'evidence': [{'field': 'recordCount', 'value': '2'}]}),
            ('boolean_fact', {'evidence': [{'field': 'recordCount', 'value': False}]}),
            ('missing_required_fact', {'evidence': [{'field': 'status', 'value': 'Completed'}]}),
            ('absent_context_field', {'evidence': [{'field': 'errorCode', 'value': 'internal_error'}]}),
            ('empty_evidence', {'evidence': []}),
            ('blank_reason', {'reason': '  '}),
            ('confidence_high', {'confidence': 1.1}),
            ('confidence_bool', {'confidence': True}),
            ('confidence_nan', {'confidence': float('nan')}),
            ('auto_confirm', {'decision': {'choice': 'accept', 'comment': SECRET}}),
            ('state_override', {'status': 'Completed'}),
            ('extra_actor', {'actor': SECRET}),
            ('dataset_side_effect', None),
        ]
        with TestClient(app) as client:
            for name, change in cases:
                with self.subTest(case=name):
                    job = support.post_job(client, name)
                    before = old_snapshot(app)
                    calls = source.calls
                    total = count_proposals(app)

                    def invalid(parameters, job_id=None):
                        reply = original(parameters, job_id)
                        if change is None:
                            return ToolResult(reply.data, dataset_id='forbidden')
                        reply.data.update(change)
                        return reply

                    with self.assertLogs('amd.events', level='INFO') as capture:
                        with patch.object(tool, 'execute', side_effect=invalid):
                            rejected = client.post(job + '/analysis')
                        self.assertEqual(rejected.status_code, 502, rejected.text)
                        self.assertEqual(rejected.json()['code'], 'agent_invalid_response')
                        self.assertNotIn(SECRET, rejected.text)
                        self.assertNotIn(SECRET, '\n'.join(capture.output))
                        event = next(e for e in events(capture) if e['event'] == 'agent.analysis.finished')
                        self.assertEqual(event['error_code'], 'agent_invalid_response')
                        self.assertEqual(event['outcome'], 'failed')
                        self.assertNotIn('proposal_id', event)
                    self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
                    self.assertEqual(count_proposals(app), total)
                    self.assertEqual(old_snapshot(app), before)
                    recovered = client.post(job + '/analysis')
                    self.assertEqual(recovered.status_code, 200, recovered.text)
                    self.assertEqual(recovered.json()['proposal']['status'], 'Pending')
                    self.assertEqual(count_proposals(app), total + 1)
                    self.assertEqual(old_snapshot(app), before)
                    self.assertEqual(source.calls, calls)

    def test_unknown_active_and_regular_reads_never_invoke_agent(self):
        app = self.app(FakeIntermagnetSource())
        with TestClient(app) as client, patch.object(app.state.agent.tool, 'execute') as run:
            created, _ = app.state.jobs.get_or_create('import', 'created', {}, JobKind.IMPORT)
            downloading, _ = app.state.jobs.get_or_create('import', 'downloading', {}, JobKind.IMPORT)
            from core.job import JobState
            downloading.start()
            app.state.jobs.save_state(downloading, JobState.CREATED)
            for job_id, expected in ((created.id, 409), (downloading.id, 409), ('unknown', 404)):
                path = '/v1/jobs/' + job_id
                client.get(path)
                client.get(path + '/analysis')
                self.assertEqual(client.post(path + '/analysis').status_code, expected)
            run.assert_not_called()
            self.assertEqual(count_proposals(app), 0)

    def test_different_concurrent_valid_replies_share_persisted_winner(self):
        source = FakeIntermagnetSource()
        app = self.app(source)
        tool = app.state.agent.tool
        original = tool.execute
        barrier = threading.Barrier(2, timeout=5)
        with TestClient(app) as client, ThreadPoolExecutor(max_workers=2) as pool:
            job = support.post_job(client)
            before = old_snapshot(app)

            def different(parameters, job_id=None):
                reply = original(parameters, job_id)
                reply.data['reason'] = 'Review candidate ' + str(barrier.wait())
                return reply

            with self.assertLogs('amd.events', level='INFO') as capture:
                with patch('api.agent_service.AGENT_TIMEOUT', 10), patch.object(tool, 'execute', side_effect=different):
                    results = list(pool.map(lambda _: client.post(job + '/analysis'), range(2)))
            self.assertEqual([r.status_code for r in results], [200, 200])
            self.assertEqual(results[0].json(), results[1].json())
            self.assertEqual(results[0].json(), client.get(job + '/analysis').json())
            self.assertEqual(count_proposals(app), 1)
            terminal = [e for e in events(capture) if e['event'] == 'agent.analysis.finished']
            self.assertEqual(sorted(e['outcome'] for e in terminal), ['completed', 'replayed'])
            self.assertEqual(len({e['correlation_id'] for e in terminal}), 2)
            self.assertEqual(len({e['proposal_id'] for e in terminal}), 1)
            self.assertEqual(old_snapshot(app), before)
            self.assertEqual(source.calls, 1)

    def test_lost_decision_response_replayed_exactly_after_restart(self):
        source = FakeIntermagnetSource()
        app = self.app(source)
        target = None
        lost = False

        async def drop_first_response(scope, receive, send):
            nonlocal lost
            if scope['type'] == 'http' and scope['method'] == 'POST' and scope['path'] == target and not lost:
                lost = True

                async def discard(message):
                    pass

                await app(scope, receive, discard)
                # The server finished and committed, but the client did not receive a response.
                raise httpx.ReadError('Simulated response loss after ASGI completion')
            await app(scope, receive, send)

        with TestClient(drop_first_response) as client:
            job = support.post_job(client)
            before = old_snapshot(app)
            proposal = client.post(job + '/analysis').json()['proposal']
            target = support.decision_path(job, proposal)
            body = {'choice': 'accept', 'comment': '  Verified  '}
            with self.assertRaises(httpx.ReadError):
                client.post(target, json=body)
            persisted = app.state.agent.read(job.split('/')[-1]).model_dump()
            self.assertEqual(persisted['proposal']['status'], 'Accepted')
            self.assertEqual(persisted['proposal']['decision']['comment'], body['comment'])
        with TestClient(self.app(source)) as client:
            replay = client.post(target, json=body)
            self.assertEqual(replay.status_code, 200)
            self.assertEqual(replay.json(), persisted)
            self.assertEqual(client.get(job + '/analysis').json(), persisted)
            self.assertEqual(client.post(target, json=dict(body, choice='reject')).status_code, 409)
        self.assertEqual(old_snapshot(app), before)
        self.assertEqual(source.calls, 1)

    def test_storage_failure_rolls_back_and_no_false_success_event(self):
        app = self.app(FakeIntermagnetSource())
        repo = app.state.agent.proposals
        read = repo._read

        def fail_after_write(con, job_id):
            row = read(con, job_id)
            if row is not None:
                raise RuntimeError(SECRET)
            return row

        with TestClient(app) as client:
            job = support.post_job(client)
            before = old_snapshot(app)
            with self.assertLogs('amd.events', level='INFO') as capture:
                with patch.object(repo, '_read', side_effect=fail_after_write):
                    response = client.post(job + '/analysis')
            self.assertEqual(response.status_code, 500)
            self.assertEqual(response.json()['code'], 'storage_error')
            self.assertNotIn(SECRET, '\n'.join(capture.output))
            self.assertEqual(count_proposals(app), 0)
            self.assertEqual([e['outcome'] for e in events(capture)
                              if e['event'] == 'agent.analysis.finished'], ['failed'])
            proposal = client.post(job + '/analysis').json()['proposal']
            body = {'choice': 'reject', 'comment': SECRET}
            path = support.decision_path(job, proposal)
            with self.assertLogs('amd.events', level='INFO') as capture:
                with patch.object(repo, '_read', side_effect=fail_after_write):
                    rejected = client.post(path, json=body)
            self.assertEqual(rejected.status_code, 500)
            self.assertNotIn(SECRET, rejected.text)
            self.assertNotIn(SECRET, '\n'.join(capture.output))
            self.assertEqual([e['outcome'] for e in events(capture)
                              if e['event'] == 'agent.decision.finished'], ['failed'])
            self.assertEqual(client.get(job + '/analysis').json()['proposal'], proposal)
            self.assertEqual(client.post(path, json=body).json()['proposal']['status'], 'Rejected')
            self.assertEqual(old_snapshot(app), before)

    def test_v1_schema_upgrade_and_restart_preserve_old_client(self):
        source = FakeIntermagnetSource()
        app = self.app(source)
        module = type(app.state.db).__module__
        folder = 'postgres_migrations' if module == 'storage.postgres' else 'migrations'
        initial = Path(__file__).resolve().parents[1] / 'storage' / folder / '001_initial.sql'
        # Start with the actual P7 schema; interact only through the old HTTP operations.
        with patch(module + '.Path') as path_class:
            path_class.return_value.with_name.return_value.glob.return_value = [initial]
            with TestClient(app) as client:
                job = support.post_job(client)
                original = {suffix: client.get(job + suffix).json() for suffix in ('', '/result')}
        before = old_snapshot(app)
        with app.state.db.transaction() as con:
            self.assertEqual([row['version'] for row in con.execute('SELECT version FROM schema_migrations')], [1])
        with TestClient(self.app(source)) as client:
            self.assertEqual(client.get('/health/ready').status_code, 200)
            self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
            proposal = client.post(job + '/analysis').json()['proposal']
            path = support.decision_path(job, proposal)
            body = {'choice': 'accept', 'comment': 'Reviewed after upgrade'}
            saved = client.post(path, json=body).json()
            self.assertEqual(saved['proposal']['status'], 'Accepted')
        with TestClient(self.app(source)) as client:
            self.assertEqual(client.get(job + '/analysis').json(), saved)
            for suffix, expected in original.items():
                self.assertEqual(client.get(job + suffix).json(), expected)
            self.assertEqual(client.post(path, json=body).json(), saved)
            self.assertEqual(support.post_job(client), job)
        self.assertEqual(old_snapshot(app), before)
        self.assertEqual(source.calls, 1)


class TestP8AcceptanceSQLite(AcceptanceChecks, unittest.TestCase):
    setUp = support.TestAgentSQLite.setUp
    app = support.TestAgentSQLite.app

    def test_real_http_source_unchanged_and_safe_linked_events(self):
        payload = scalar_payload(SCALAR_ROWS)
        payload['description'] = SECRET
        outage = HapiFakeReply(503, {'Content-Type': 'text/plain', 'Retry-After': '0'}, SECRET.encode())
        with HapiFake((json_reply(payload), outage, outage)) as fake:
            app = self.app(HapiHttpSource(fake.base_url))
            tool = app.state.agent.tool
            original = tool.execute

            def advice_with_private_text(parameters, job_id=None):
                reply = original(parameters, job_id)
                reply.data['reason'] = SECRET
                return reply

            with self.assertLogs('amd.events', level='INFO') as capture, TestClient(app) as client:
                success = support.post_job(client, SECRET, BODY)
                failed = support.post_job(client, SECRET + '-failed', BODY)
                old = {job: (client.get(job).json(), client.get(job + '/result').json())
                       for job in (success, failed)}
                self.assertEqual(old[success][0]['status'], 'Completed')
                self.assertEqual(old[failed][0]['status'], 'Failed')
                calls = len(fake.requests)
                self.assertEqual(calls, 3)
                before = old_snapshot(app)
                with patch.object(tool, 'execute', side_effect=advice_with_private_text):
                    analysis = client.post(success + '/analysis', headers={HEADER: SECRET})
                    failure_advice = client.post(failed + '/analysis')
                self.assertEqual(analysis.status_code, 200)
                self.assertEqual(failure_advice.status_code, 200)
                proposal = analysis.json()['proposal']
                accepted = client.post(support.decision_path(success, proposal),
                                       json={'choice': 'accept', 'comment': SECRET})
                rejected = client.post(support.decision_path(failed, failure_advice.json()['proposal']),
                                       json={'choice': 'reject', 'comment': SECRET})
                self.assertEqual(accepted.json()['proposal']['status'], 'Accepted')
                self.assertEqual(rejected.json()['proposal']['status'], 'Rejected')
                self.assertEqual(client.post(success + '/analysis').json(), accepted.json())
                self.assertEqual(client.post(support.decision_path(success, proposal),
                                             json={'choice': 'reject', 'comment': SECRET}).status_code, 409)
                for job, expected in old.items():
                    self.assertEqual((client.get(job).json(), client.get(job + '/result').json()), expected)
                self.assertEqual(old_snapshot(app), before)
                self.assertEqual(len(fake.requests), calls)
            self.assertNotIn(SECRET, '\n'.join(capture.output))
            terminal = [e for e in events(capture) if e['event'] in
                        ('agent.analysis.finished', 'agent.decision.finished')]
            first = next(e for e in terminal if e.get('correlation_id') == analysis.headers[HEADER])
            second = next(e for e in terminal if e.get('correlation_id') == accepted.headers[HEADER])
            self.assertNotEqual(first['correlation_id'], second['correlation_id'])
            self.assertEqual(first['job_id'], second['job_id'])
            self.assertEqual(first['proposal_id'], second['proposal_id'])
            self.assertEqual(first['proposal_id'], proposal['proposalId'])
            self.assertTrue(any(e.get('decision') == 'reject' and e['outcome'] == 'completed' for e in terminal))
            self.assertTrue(any(e['outcome'] == 'replayed' for e in terminal))
            self.assertTrue(any(e.get('error_code') == 'decision_conflict' for e in terminal))
            allowed = {'time', 'level', 'event', 'correlation_id', 'job_id', 'operation',
                       'outcome', 'error_code', 'status_code', 'attempt', 'proposal_id', 'decision'}
            self.assertTrue(all(e.keys() <= allowed for e in events(capture)))
            if os.environ.get('AMD_PRINT_P8_EVENTS') == '1':
                for event in terminal:
                    print(json.dumps(event, ensure_ascii=False))

    def test_timeout_and_exception_log_safe_reason_and_no_late_write(self):
        app = self.app(FakeIntermagnetSource())
        original = app.state.agent.tool.execute
        entered, release, exited = threading.Event(), threading.Event(), threading.Event()

        def slow(parameters, job_id=None):
            entered.set()
            try:
                release.wait(5)
                return original(parameters, job_id)
            finally:
                exited.set()

        with TestClient(app) as client:
            job = support.post_job(client)
            try:
                with self.assertLogs('amd.events', level='INFO') as capture:
                    with patch('api.agent_service.AGENT_TIMEOUT', 0.2), patch.object(app.state.agent.tool, 'execute', side_effect=slow):
                        response = client.post(job + '/analysis')
                    self.assertTrue(entered.is_set())
                    self.assertEqual(response.status_code, 503)
                    self.assertEqual(response.json()['code'], 'agent_timeout')
                    self.assertIsNone(client.get(job + '/analysis').json()['proposal'])
                    with patch.object(app.state.agent.tool, 'execute', side_effect=RuntimeError(SECRET)):
                        response = client.post(job + '/analysis')
                    self.assertEqual(response.status_code, 502)
            finally:
                release.set()
            self.assertTrue(exited.wait(2))
            self.assertEqual(count_proposals(app), 0)
            self.assertNotIn(SECRET, '\n'.join(capture.output))
            terminal = [e for e in events(capture) if e['event'] == 'agent.analysis.finished']
            self.assertEqual([e['error_code'] for e in terminal], ['agent_timeout', 'agent_invalid_response'])
            self.assertEqual(client.post(job + '/analysis').status_code, 200)


@unittest.skipUnless(os.environ.get('AMD_TEST_POSTGRES_DSN'), 'AMD_TEST_POSTGRES_DSN is required')
class TestP8AcceptancePostgres(AcceptanceChecks, unittest.TestCase):
    setUp = support.TestAgentPostgres.setUp
    app = support.TestAgentPostgres.app
