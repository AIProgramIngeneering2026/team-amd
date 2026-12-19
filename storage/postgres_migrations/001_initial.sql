CREATE TABLE jobs (
    id TEXT PRIMARY KEY,
    kind TEXT NOT NULL CHECK (kind IN ('import', 'process')),
    state TEXT NOT NULL CHECK (state IN ('Created', 'Downloading', 'Processing', 'Completed', 'Failed')),
    dataset_id TEXT,
    error_json TEXT,
    CHECK ((state = 'Completed') = (dataset_id IS NOT NULL)),
    CHECK ((state = 'Failed') = (error_json IS NOT NULL))
);

CREATE TABLE idempotency_keys (
    key TEXT PRIMARY KEY,
    request_signature TEXT NOT NULL,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs(id)
);

CREATE TABLE datasets (
    dataset_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs(id),
    dataset_kind TEXT NOT NULL CHECK (dataset_kind IN ('raw', 'processed')),
    payload TEXT NOT NULL
);

ALTER TABLE jobs ADD CONSTRAINT jobs_dataset_fk
    FOREIGN KEY (dataset_id) REFERENCES datasets(dataset_id)
    DEFERRABLE INITIALLY DEFERRED;
