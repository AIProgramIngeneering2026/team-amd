import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from fastapi.testclient import TestClient
from api.app import create_app
from core.contracts import ToolResult
from core.job import JobKind,JobState
from storage import database
from storage.database import Database
from storage.repositories import SQLiteJobRepository
from tests.test_api import BODY
from tests.test_import_tool import FakeIntermagnetSource


class TestP4Storage(unittest.TestCase):
    def setUp(self):
        self.temp=tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.path=Path(self.temp.name)/'test.sqlite3'

    def test_migrations_empty_and_repeat(self):
        db=Database(self.path); db.migrate(); db.migrate()
        with db.transaction() as con:
            self.assertEqual([r[0] for r in con.execute('SELECT version FROM schema_migrations ORDER BY version')],[1,2])
            tables={r[0] for r in con.execute("SELECT name FROM sqlite_master WHERE type='table'")}
            self.assertTrue({'jobs','datasets','idempotency_keys','schema_migrations','agent_proposals'} <= tables)
            self.assertEqual(con.execute('PRAGMA foreign_keys').fetchone()[0],1)

    def test_migrations_when_sql_is_incomplete_roll_back_schema_and_ledger(self):
        migrations = Path(self.temp.name) / "migrations"
        migrations.mkdir()
        first = migrations / "001_initial.sql"
        first.write_text("CREATE TABLE test_rows (id INTEGER PRIMARY KEY);\n", encoding="utf-8")
        second = migrations / "002_next.sql"
        second.write_text("CREATE TABLE unfinished (id INTEGER", encoding="utf-8")
        db = Database(self.path)

        with patch.object(database, "__file__", str(migrations.parent / "database.py")):
            with self.assertRaisesRegex(ValueError, "Incomplete SQL migration"):
                db.migrate()
            with db.transaction() as con:
                names_after_failure = [r[0] for r in con.execute(
                    "SELECT name FROM sqlite_master WHERE type='table'"
                )]
            second.write_text("CREATE TABLE next_rows (id INTEGER PRIMARY KEY);\n", encoding="utf-8")
            db.migrate()
            with db.transaction() as con:
                versions = [r[0] for r in con.execute(
                    "SELECT version FROM schema_migrations ORDER BY version"
                )]

        self.assertEqual(names_after_failure, [])
        self.assertEqual(versions, [1, 2])

    def test_restart_preserves_result_and_key(self):
        source=FakeIntermagnetSource()
        with TestClient(create_app(self.path,source)) as c:
            receipt=c.post('/v1/jobs',json=BODY,headers={'Idempotency-Key':'key'}).json()
            job=receipt['jobId']; status=c.get('/v1/jobs/'+job).json(); result=c.get('/v1/jobs/'+job+'/result').json()
        new_source=FakeIntermagnetSource()
        with TestClient(create_app(self.path,new_source)) as c:
            self.assertEqual(c.get('/v1/jobs/'+job).json(),status)
            self.assertEqual(c.get('/v1/jobs/'+job+'/result').json(),result)
            self.assertEqual(c.post('/v1/jobs',json=BODY,headers={'Idempotency-Key':'key'}).json(),receipt)
            self.assertEqual(new_source.calls,0)

    def test_recover_interrupted(self):
        db=Database(self.path); db.migrate(); repo=SQLiteJobRepository(db)
        job,_=repo.get_or_create('import','key',{},JobKind.IMPORT)
        job.start(); repo.save_state(job,JobState.CREATED)
        created,_=repo.get_or_create('import','key2',{},JobKind.IMPORT)
        with TestClient(create_app(self.path)) as c:
            for j in (job,created):
                response=c.get('/v1/jobs/'+j.id).json()
                self.assertEqual(response['status'],'Failed')
                self.assertEqual(response['error']['code'],'job_interrupted')

    def test_n46_rollback_after_dataset_insert(self):
        app=create_app(self.path,FakeIntermagnetSource())
        jobs=app.state.jobs; original=jobs.save_state
        def fail_after_update(job, previous):
            original(job,previous)
            if job.state==JobState.COMPLETED:
                raise RuntimeError('simulated fault after both writes')
        with TestClient(app) as c, patch.object(jobs,'save_state',side_effect=fail_after_update):
            r=c.post('/v1/jobs',json=BODY,headers={'Idempotency-Key':'k'}); self.assertEqual(r.status_code,201,r.text)
            job=r.json()['jobId']; self.assertEqual(c.get('/v1/jobs/'+job).json()['status'],'Failed')
            self.assertEqual(c.get('/v1/jobs/'+job+'/result').status_code,500)
            with app.state.db.transaction() as con:
                self.assertEqual(con.execute('SELECT count(*) FROM datasets').fetchone()[0],0)
                self.assertIsNone(con.execute('SELECT dataset_id FROM jobs WHERE id=?',(job,)).fetchone()[0])

    def test_n46_missing_dataset_prevents_completion(self):
        app=create_app(self.path,FakeIntermagnetSource())
        tool=app.state.dispatcher._registry.get('import')
        with TestClient(app) as c, patch.object(tool,'execute',return_value=ToolResult(data={},dataset_id='fake')):
            r=c.post('/v1/jobs',json=BODY,headers={'Idempotency-Key':'k'}); self.assertEqual(r.status_code,201,r.text)
            self.assertEqual(c.get('/v1/jobs/'+r.json()['jobId']).json()['status'],'Failed')
            self.assertEqual(app.state.datasets.all(),[])
