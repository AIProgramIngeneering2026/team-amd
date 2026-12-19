import json
from dataclasses import asdict
from core.datasets import Dataset
from core.errors import DomainError
from core.job import Job, JobState
from core.repository import request_signature


def _json(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False)


class SqlJobRepository:
    def __init__(self, db):
        self.db = db

    @staticmethod
    def _restore(row):
        error = DomainError(**json.loads(row['error_json'])) if row['error_json'] else None
        return Job.restore(row['id'], row['kind'], row['state'], row['dataset_id'], error)

    def _existing(self, con, key, signature):
        row = con.execute('SELECT request_signature, job_id FROM idempotency_keys WHERE key=?', (key,)).fetchone()
        if row is None:
            return None
        if row['request_signature'] != signature:
            raise DomainError('idempotency_conflict', 'Key already used with different parameters', {'field': 'idempotency_key'})
        return self.get(row['job_id'])

    def find_existing(self, operation, idempotency_key, parameters):
        signature = request_signature(operation, idempotency_key, parameters)
        with self.db.transaction() as con:
            return self._existing(con, idempotency_key, signature)

    def get_or_create(self, operation, idempotency_key, parameters, kind):
        signature = request_signature(operation, idempotency_key, parameters)
        with self.db.transaction(write=True) as con:
            self.db.lock_job_key(con, idempotency_key)
            existing = self._existing(con, idempotency_key, signature)
            if existing is not None:
                return existing, False
            job = Job(kind)
            con.execute('INSERT INTO jobs(id,kind,state) VALUES (?,?,?)', (job.id, job.kind.value, job.state.value))
            con.execute('INSERT INTO idempotency_keys VALUES (?,?,?)', (idempotency_key, signature, job.id))
            return job, True

    def get(self, job_id):
        with self.db.transaction() as con:
            row = con.execute('SELECT * FROM jobs WHERE id=?', (job_id,)).fetchone()
            if row is None:
                raise DomainError('job_not_found', 'Job not found')
            return self._restore(row)

    def all(self):
        with self.db.transaction() as con:
            return [self._restore(row) for row in con.execute('SELECT * FROM jobs')]

    def save_state(self, job, previous):
        with self.db.transaction(write=True) as con:
            if job.state == JobState.COMPLETED:
                row = con.execute('SELECT dataset_id FROM datasets WHERE job_id=? AND dataset_id=?', (job.id, job.dataset_id)).fetchone()
                if row is None:
                    raise DomainError('storage_error', 'Job result was not saved')
            changed = con.execute('UPDATE jobs SET state=?,dataset_id=?,error_json=? WHERE id=? AND state=?',
                                  (job.state.value, job.dataset_id, _json(job.error.to_dict()) if job.error else None, job.id, previous.value))
            if changed.rowcount != 1:
                raise DomainError('invalid_job_transition', 'Job state has changed')


class SqlDatasetRepository:
    def __init__(self, db, jobs):
        self.db, self.jobs = db, jobs

    def save(self, dataset):
        if dataset.dataset_kind not in {'raw', 'processed'} or type(dataset.record_count) is not int or dataset.record_count < 0:
            raise DomainError('storage_error', 'Invalid dataset')
        with self.db.transaction(write=True) as con:
            expected = JobState.DOWNLOADING if dataset.dataset_kind == 'raw' else JobState.PROCESSING
            if self.jobs.get(dataset.job_id).state != expected:
                raise DomainError('storage_error', 'Dataset must belong to a running Job')
            if dataset.dataset_kind == 'processed' and self.get(dataset.source_raw_dataset_id).dataset_kind != 'raw':
                raise DomainError('storage_error', 'Source dataset must be raw')
            con.execute('INSERT INTO datasets VALUES (?,?,?,?)',
                        (dataset.dataset_id, dataset.job_id, dataset.dataset_kind, _json(asdict(dataset))))

    def get(self, dataset_id):
        with self.db.transaction() as con:
            row = con.execute('SELECT d.payload FROM datasets d JOIN jobs j ON j.id=d.job_id '
                              'WHERE d.dataset_id=? AND j.state=\'Completed\' AND j.dataset_id=d.dataset_id', (dataset_id,)).fetchone()
            if row is None:
                raise DomainError('dataset_not_found', 'Dataset not found')
            return Dataset(**json.loads(row["payload"]))

    def all(self):
        with self.db.transaction() as con:
            rows = con.execute('SELECT d.payload FROM datasets d JOIN jobs j ON j.id=d.job_id '
                               'WHERE j.state=\'Completed\' AND j.dataset_id=d.dataset_id')
            return sorted((Dataset(**json.loads(r["payload"])) for r in rows), key=lambda d: (d.created_at, d.dataset_id))


# Preserve the public names used by the pre-PostgreSQL tests and callers.
SQLiteJobRepository = SqlJobRepository
SQLiteDatasetRepository = SqlDatasetRepository
