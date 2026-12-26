"""Live PostgreSQL checks. CI supplies an isolated test database DSN."""
import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from contextlib import closing
from copy import deepcopy
from pathlib import Path
from uuid import uuid4
from unittest.mock import patch

import anyio
import httpx
from fastapi.testclient import TestClient

from api.app import create_app
from api.hapi_http import HapiHttpSource
from core.errors import DomainError
from core.job import JobKind, JobState
from scripts.migrate_sqlite_to_postgres import MigrationError, migrate_sqlite, source_snapshot
from storage.database import Database
from storage.postgres import PostgresDatabase
from storage.repositories import SqlJobRepository
from tests.test_hapi_integration import BODY, SCALAR_ROWS, scalar_payload
from tests.test_import_tool import FakeIntermagnetSource


def post(client, key="probe", body=BODY):
    return client.post("/v1/jobs", json=body, headers={"Idempotency-Key": key})


def result_path(receipt):
    return "/v1/jobs/" + receipt.json()["jobId"] + "/result"


class TestMigrationSource(unittest.TestCase):
    def test_missing_source_is_not_created(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "missing.sqlite3"
            with self.assertRaises(MigrationError):
                with source_snapshot(path):
                    self.fail("Missing source should be rejected")
            self.assertFalse(path.exists())

    def test_unfinished_source_refuses_migration_before_contacting_target(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.sqlite3"
            db = Database(path)
            db.migrate()
            SqlJobRepository(db).get_or_create("import", "probe", {}, JobKind.IMPORT)
            with self.assertRaisesRegex(MigrationError, "interrupted"):
                migrate_sqlite(path, None)


@unittest.skipUnless(os.environ.get("AMD_TEST_POSTGRES_DSN"), "AMD_TEST_POSTGRES_DSN is required")
class TestPostgres(unittest.TestCase):
    def setUp(self):
        import psycopg
        from psycopg import sql
        from psycopg.conninfo import make_conninfo

        root_dsn = os.environ["AMD_TEST_POSTGRES_DSN"]
        schema = "p7_" + uuid4().hex

        def drop_schema():
            with psycopg.connect(root_dsn, autocommit=True) as connection:
                connection.execute(sql.SQL("DROP SCHEMA IF EXISTS {} CASCADE").format(sql.Identifier(schema)))

        with psycopg.connect(root_dsn, autocommit=True) as connection:
            connection.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        self.addCleanup(drop_schema)
        self.dsn = make_conninfo(root_dsn, options=f"-c search_path={schema}")
        self.db = PostgresDatabase(self.dsn)
        self.db.migrate()

    def app(self, source=None):
        return create_app(source=source, database_url=self.dsn)

    def counts(self):
        with self.db.transaction() as con:
            return tuple(con.execute(f"SELECT count(*) AS n FROM {table}").fetchone()["n"]
                         for table in ("jobs", "datasets", "idempotency_keys"))

    def test_readiness_with_real_postgres(self):
        with TestClient(self.app()) as client:
            self.assertEqual(client.get("/health/live").status_code, 200)
            self.assertEqual(client.get("/health/ready").status_code, 200)

    def test_migrations_and_failed_initial_transition(self):
        self.db.migrate()
        with self.db.transaction(write=True) as con:
            self.assertEqual([row["version"] for row in con.execute("SELECT version FROM schema_migrations ORDER BY version")], [1, 2])
            con.execute("""
                CREATE FUNCTION reject_start() RETURNS trigger LANGUAGE plpgsql AS $$
                BEGIN
                    IF NEW.state = 'Downloading' THEN RAISE EXCEPTION 'test failure'; END IF;
                    RETURN NEW;
                END; $$
            """)
            con.execute("CREATE TRIGGER reject_start BEFORE UPDATE ON jobs "
                        "FOR EACH ROW EXECUTE FUNCTION reject_start()")
        source = FakeIntermagnetSource()
        with TestClient(self.app(source)) as client:
            receipt = post(client)
            self.assertEqual(receipt.status_code, 201)
            self.assertEqual(client.get(result_path(receipt)).status_code, 500)
            self.assertEqual(post(client).json(), receipt.json())
        self.assertEqual(source.calls, 0)
        self.assertEqual(self.counts(), (1, 0, 1))

    def test_concurrent_key_reservation_and_conflict(self):
        for conflicting in (False, True):
            with self.subTest(conflicting=conflicting):
                source = FakeIntermagnetSource()
                app = self.app(source)
                tool = app.state.dispatcher._registry.get("import")
                validate = tool.validate
                barrier = threading.Barrier(2, timeout=10)

                def simultaneous_validation(parameters):
                    validate(parameters)
                    barrier.wait()

                other = deepcopy(BODY)
                if conflicting:
                    other["parameters"]["observatoryId"] = "KAK"
                key = f"race-{conflicting}"
                with TestClient(app) as client, patch.object(tool, "validate", simultaneous_validation):
                    with ThreadPoolExecutor(max_workers=2) as pool:
                        first = pool.submit(post, client, key, BODY)
                        second = pool.submit(post, client, key, other)
                        responses = [first.result(timeout=15), second.result(timeout=15)]
                if conflicting:
                    self.assertEqual(sorted(r.status_code for r in responses), [201, 422])
                    failed = next(r for r in responses if r.status_code == 422)
                    self.assertEqual(failed.json()["code"], "idempotency_conflict")
                else:
                    self.assertEqual([r.status_code for r in responses], [201, 201])
                    self.assertEqual(responses[0].json(), responses[1].json())
                self.assertEqual(source.calls, 1)
        self.assertEqual(self.counts(), (2, 2, 2))

    def test_result_and_completion_roll_back_together(self):
        source = FakeIntermagnetSource()
        app = self.app(source)
        save = app.state.jobs.save_state

        def fail_completion(job, previous):
            if job.state == JobState.COMPLETED:
                with app.state.db.transaction() as con:
                    self.assertEqual(con.execute("SELECT count(*) AS n FROM datasets").fetchone()["n"], 1)
                raise DomainError("storage_error", "test")
            save(job, previous)

        with TestClient(app) as client, patch.object(app.state.jobs, "save_state", fail_completion):
            receipt = post(client)
            self.assertEqual(receipt.status_code, 201)
            self.assertEqual(client.get(result_path(receipt)).status_code, 500)
            self.assertEqual(post(client).json(), receipt.json())
        self.assertEqual(self.counts(), (1, 0, 1))

    def test_http_wait_does_not_hold_postgres_table_locks(self):
        started, release = threading.Event(), threading.Event()

        async def reply(request):
            started.set()
            self.assertTrue(await anyio.to_thread.run_sync(release.wait, 8))
            return httpx.Response(200, json=scalar_payload(SCALAR_ROWS))

        source = HapiHttpSource("http://127.0.0.1:1/hapi", transport=httpx.MockTransport(reply),
                                attempt_timeout=10, operation_timeout=12)
        with TestClient(self.app(source)) as client, ThreadPoolExecutor(max_workers=1) as pool:
            pending = pool.submit(post, client)
            try:
                self.assertTrue(started.wait(5))
                with self.db.transaction(write=True) as con:
                    con.execute("LOCK TABLE jobs, datasets, idempotency_keys IN ACCESS EXCLUSIVE MODE NOWAIT")
            finally:
                release.set()
            receipt = pending.result(timeout=10)
            self.assertEqual(client.get(result_path(receipt)).status_code, 200)
        self.assertEqual(self.counts(), (1, 1, 1))

    def test_restart_recovers_interrupted_job(self):
        job, _ = SqlJobRepository(self.db).get_or_create("import", "probe", {}, JobKind.IMPORT)
        with TestClient(self.app()) as client:
            response = client.get("/v1/jobs/" + job.id)
            self.assertEqual(response.json()["status"], "Failed")
            self.assertEqual(response.json()["error"]["code"], "job_interrupted")
        self.assertEqual(self.counts(), (1, 0, 1))

    def test_migrate_completed_and_failed_jobs_preserves_api_and_replay(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.sqlite3"
            legacy_app = create_app(path, FakeIntermagnetSource())
            with TestClient(legacy_app) as legacy:
                raw = post(legacy, "raw")
                raw_result = legacy.get(result_path(raw)).json()
                process = {"operation": "process", "parameters": {
                    "rawDatasetId": raw_result["datasetId"], "methodId": "count_records", "parameters": {}
                }}
                processed = post(legacy, "processed", process)
                processed_result = legacy.get(result_path(processed)).json()
                analysis_path = "/v1/jobs/" + raw.json()["jobId"] + "/analysis"
                proposal = legacy.post(analysis_path).json()["proposal"]
                decision = legacy.post(analysis_path + "/" + proposal["proposalId"] + "/decision",
                                       json={"choice": "accept", "comment": "Reviewed"}).json()
            failed_app = create_app(path, HapiHttpSource("http://127.0.0.1:1/hapi",
                transport=httpx.MockTransport(lambda _: httpx.Response(200, text="invalid MIME"))))
            with TestClient(failed_app) as legacy:
                failed = post(legacy, "failed")
                failed_result = legacy.get(result_path(failed))
                self.assertEqual(failed_result.status_code, 502)
            self.assertEqual(migrate_sqlite(path, self.db),
                             {"jobs": 3, "datasets": 2, "idempotency_keys": 3, "agent_proposals": 1})
            with self.assertRaisesRegex(MigrationError, "empty"):
                migrate_sqlite(path, self.db)
            with closing(sqlite3.connect(path)) as source, self.db.transaction() as destination:
                for table in ("jobs", "datasets", "idempotency_keys", "agent_proposals"):
                    left = source.execute(f"SELECT * FROM {table}").fetchall()
                    right = [tuple(row.values()) for row in destination.execute(f"SELECT * FROM {table}")]
                    self.assertEqual(set(left), set(right))
            unused = FakeIntermagnetSource()
            with TestClient(self.app(unused)) as client:
                self.assertEqual(post(client, "raw").json(), raw.json())
                self.assertEqual(post(client, "processed", process).json(), processed.json())
                self.assertEqual(post(client, "failed").json(), failed.json())
                self.assertEqual(client.get(result_path(raw)).json(), raw_result)
                self.assertEqual(client.get(analysis_path).json(), decision)
                self.assertEqual(client.get(result_path(processed)).json(), processed_result)
                self.assertEqual(client.get(result_path(failed)).json(), failed_result.json())
            self.assertEqual(unused.calls, 0)
            self.assertEqual(self.counts(), (3, 2, 3))

    def test_failed_transfer_rolls_back_all_rows(self):
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "source.sqlite3"
            with TestClient(create_app(path, FakeIntermagnetSource())) as client:
                self.assertEqual(post(client).status_code, 201)
            with self.db.transaction(write=True) as con:
                con.execute("""
                    CREATE FUNCTION reject_key() RETURNS trigger LANGUAGE plpgsql AS $$
                    BEGIN RAISE EXCEPTION 'test failure'; END; $$
                """)
                con.execute("CREATE TRIGGER reject_key BEFORE INSERT ON idempotency_keys "
                            "FOR EACH ROW EXECUTE FUNCTION reject_key()")
            import psycopg
            with self.assertRaises(psycopg.Error):
                migrate_sqlite(path, self.db)
            self.assertEqual(self.counts(), (0, 0, 0))
