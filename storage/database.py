"""SQLite connection scope; nested operations share the outer transaction."""
import sqlite3
from contextlib import closing, contextmanager

import anyio
from pathlib import Path
from threading import local


class Database:
    def __init__(self, path):
        self.path = str(path)
        if self.path == ':memory:':
            raise ValueError('Use a file-backed SQLite database')
        self._local = local()

    @contextmanager
    def transaction(self, write=False):
        existing = getattr(self._local, 'connection', None)
        if existing is not None:
            yield existing
            return
        con = sqlite3.connect(self.path, timeout=30, isolation_level=None)
        con.row_factory = sqlite3.Row
        self._local.connection = con
        try:
            con.execute('PRAGMA foreign_keys=ON')
            con.execute('BEGIN IMMEDIATE' if write else 'BEGIN')
            yield con
            con.commit()
        except BaseException:
            con.rollback()
            raise
        finally:
            self._local.connection = None
            con.close()

    async def check_ready(self):
        await anyio.to_thread.run_sync(self._check_ready, abandon_on_cancel=True)

    def _check_ready(self):
        # Opening in read-only mode prevents the probe from creating a missing database.
        uri = Path(self.path).resolve().as_uri() + "?mode=ro"
        with closing(sqlite3.connect(uri, uri=True, timeout=0.5)) as connection:
            connection.execute("SELECT 1 FROM jobs, datasets, idempotency_keys, schema_migrations, agent_proposals LIMIT 0")

    def lock_job_key(self, connection, key):
        # BEGIN IMMEDIATE already serializes SQLite writers.
        pass

    def migrate(self):
        # Bootstrap only the migration ledger; application schema lives in SQL files.
        with self.transaction(write=True) as con:
            con.execute('CREATE TABLE IF NOT EXISTS schema_migrations '
                        '(version INTEGER PRIMARY KEY, applied_at TEXT NOT NULL DEFAULT CURRENT_TIMESTAMP)')
            applied = {r[0] for r in con.execute('SELECT version FROM schema_migrations')}
            for path in sorted(Path(__file__).with_name('migrations').glob('*.sql')):
                version = int(path.name.split('_')[0])
                if version in applied:
                    continue
                statement = ''
                for line in path.read_text(encoding='utf-8').splitlines(keepends=True):
                    statement += line
                    if sqlite3.complete_statement(statement):
                        con.execute(statement)
                        statement = ''
                if statement.strip():
                    raise ValueError('Incomplete SQL migration')
                con.execute('INSERT INTO schema_migrations(version) VALUES (?)', (version,))
