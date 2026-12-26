"""PostgreSQL storage with one connection per outer transaction."""
from contextlib import contextmanager
from pathlib import Path
from threading import local

import anyio


class _Connection:
    """Adapt the shared repository's static SQL placeholders to psycopg."""

    def __init__(self, connection):
        self._connection = connection

    def execute(self, statement, parameters=None):
        # Repository SQL is fixed by the application. Values are bound separately.
        return self._connection.execute(statement.replace("?", "%s"), parameters)


class PostgresDatabase:
    def __init__(self, dsn):
        if not isinstance(dsn, str) or not dsn.strip():
            raise ValueError("A PostgreSQL connection string is required")
        self._dsn = dsn
        self._local = local()

    @contextmanager
    def transaction(self, write=False):
        existing = getattr(self._local, "connection", None)
        if existing is not None:
            yield existing
            return

        import psycopg
        from psycopg.rows import dict_row

        with psycopg.connect(self._dsn, autocommit=True, row_factory=dict_row,
                             connect_timeout=3) as connection:
            with connection.transaction():
                connection.execute("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
                adapter = _Connection(connection)
                self._local.connection = adapter
                try:
                    yield adapter
                finally:
                    self._local.connection = None

    async def check_ready(self):
        import psycopg

        connection = await psycopg.AsyncConnection.connect(
            self._dsn, autocommit=True, connect_timeout=2
        )
        try:
            await connection.execute("SELECT 1 FROM jobs, datasets, idempotency_keys, schema_migrations, agent_proposals LIMIT 0")
            cursor = await connection.execute("SELECT current_setting('transaction_read_only') = 'off'")
            if not (await cursor.fetchone())[0]:
                raise RuntimeError("The database session is read-only")
        finally:
            with anyio.CancelScope(shield=True):
                await connection.close()

    def lock_job_key(self, connection, key):
        # A second transaction rechecks the key after the first commits.
        connection.execute("SELECT pg_advisory_xact_lock(hashtextextended(?, 0))", (key,))

    def migrate(self):
        with self.transaction(write=True) as connection:
            # The two-int advisory-lock namespace is separate from the job-key locks.
            connection.execute("SELECT pg_advisory_xact_lock(100801, 1)")
            connection.execute(
                "CREATE TABLE IF NOT EXISTS schema_migrations ("
                "version INTEGER PRIMARY KEY, applied_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP)"
            )
            applied = {row["version"] for row in connection.execute(
                "SELECT version FROM schema_migrations"
            )}
            for path in sorted(Path(__file__).with_name("postgres_migrations").glob("*.sql")):
                version = int(path.name.split("_")[0])
                if version not in applied:
                    connection.execute(path.read_text(encoding="utf-8"))
                    connection.execute("INSERT INTO schema_migrations(version) VALUES (?)", (version,))
