CREATE TABLE agent_proposals (
    proposal_id TEXT PRIMARY KEY,
    job_id TEXT NOT NULL UNIQUE REFERENCES jobs(id),
    advice_json TEXT NOT NULL,
    created_at TEXT NOT NULL,
    decision_choice TEXT CHECK (decision_choice IN ('accept', 'reject')),
    decision_comment TEXT,
    decided_at TEXT,
    CHECK (
        (decision_choice IS NULL AND decision_comment IS NULL AND decided_at IS NULL)
        OR (decision_choice IS NOT NULL AND decision_comment IS NOT NULL
            AND length(trim(decision_comment)) > 0 AND decided_at IS NOT NULL)
    )
);
