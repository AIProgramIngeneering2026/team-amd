"""Copy a stopped application's SQLite history into an empty PostgreSQL schema."""
import argparse
import os
import sqlite3
from contextlib import closing, contextmanager
from pathlib import Path

from storage.postgres import PostgresDatabase


class MigrationError(Exception):
    pass


_TABLES = (
    ("jobs", ("id", "kind", "state", "dataset_id", "error_json")),
    ("datasets", ("dataset_id", "job_id", "dataset_kind", "payload")),
    ("idempotency_keys", ("key", "request_signature", "job_id")),
)

_PROPOSALS = ("agent_proposals", ("proposal_id", "job_id", "advice_json", "created_at",
                                    "decision_choice", "decision_comment", "decided_at"))


@contextmanager
def source_snapshot(path):
    source = Path(path).resolve()
    if not source.is_file():
        raise MigrationError("SQLite source file does not exist")
    with closing(sqlite3.connect(source.as_uri() + "?mode=ro", uri=True)) as connection:
        connection.execute("BEGIN")
        versions = {row[0] for row in connection.execute("SELECT version FROM schema_migrations")}
        if versions not in ({1}, {1, 2}):
            raise MigrationError("Unsupported SQLite schema version")
        if connection.execute("PRAGMA foreign_key_check").fetchone() is not None:
            raise MigrationError("SQLite source has broken references")
        if connection.execute(
            "SELECT 1 FROM jobs WHERE state NOT IN ('Completed', 'Failed') LIMIT 1"
        ).fetchone() is not None:
            raise MigrationError("Stop the SQLite service and resolve interrupted jobs before migration")
        yield connection


def migrate_sqlite(path, target):
    with source_snapshot(path) as source:
        versions = {row[0] for row in source.execute("SELECT version FROM schema_migrations")}
        tables = _TABLES + (_PROPOSALS,) if 2 in versions else _TABLES
        target.migrate()
        with target.transaction(write=True) as destination:
            # Run with both application instances stopped. Locks also enforce the empty-target check.
            destination.execute("LOCK TABLE jobs, datasets, idempotency_keys, agent_proposals IN ACCESS EXCLUSIVE MODE")
            for table, _ in _TABLES + (_PROPOSALS,):
                if destination.execute(f"SELECT 1 FROM {table} LIMIT 1").fetchone() is not None:
                    raise MigrationError("PostgreSQL target must be empty")

            counts = {}
            for table, columns in tables:
                fields = ", ".join(columns)
                placeholders = ", ".join("?" for _ in columns)
                statement = f"INSERT INTO {table} ({fields}) VALUES ({placeholders})"
                count = 0
                for row in source.execute(f"SELECT {fields} FROM {table}"):
                    destination.execute(statement, row)
                    count += 1
                counts[table] = count
            # The reverse jobs -> datasets FK is checked at commit.
    return counts


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--sqlite", required=True, type=Path)
    args = parser.parse_args()
    dsn = os.environ.get("AMD_DATABASE_URL")
    if not dsn:
        parser.exit(2, "Set AMD_DATABASE_URL for the empty PostgreSQL target.\n")
    try:
        counts = migrate_sqlite(args.sqlite, PostgresDatabase(dsn))
    except MigrationError as error:
        parser.exit(1, f"{error}\n")
    except Exception:
        # Driver diagnostics may contain data or credentials. Keep command output safe.
        parser.exit(1, "Migration failed. No partial data transfer was committed.\n")
    print("Migrated " + ", ".join(f"{table}={count}" for table, count in counts.items()))


if __name__ == "__main__":
    main()
