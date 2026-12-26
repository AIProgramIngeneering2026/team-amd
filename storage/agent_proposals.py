"""Portable, atomic proposal and operator-decision persistence."""
import json
from datetime import datetime, timezone
from uuid import uuid4

from core.errors import DomainError


def _now():
    return datetime.now(timezone.utc).isoformat()


class SqlAgentProposalRepository:
    def __init__(self, db):
        self.db = db

    @staticmethod
    def _read(con, job_id):
        row = con.execute('SELECT * FROM agent_proposals WHERE job_id=?', (job_id,)).fetchone()
        if row is None:
            return None
        choice = row['decision_choice']
        return {
            **json.loads(row['advice_json']),
            'proposalId': row['proposal_id'],
            'createdAt': row['created_at'],
            'status': 'Pending' if choice is None else ('Accepted' if choice == 'accept' else 'Rejected'),
            'decision': None if choice is None else {
                'choice': choice, 'comment': row['decision_comment'], 'decidedAt': row['decided_at'],
            },
        }

    def get(self, job_id):
        with self.db.transaction() as con:
            return self._read(con, job_id)

    def save(self, job_id, advice):
        with self.db.transaction(write=True) as con:
            changed = con.execute(
                'INSERT INTO agent_proposals (proposal_id,job_id,advice_json,created_at) '
                'VALUES (?,?,?,?) ON CONFLICT(job_id) DO NOTHING',
                (str(uuid4()), job_id, json.dumps(advice, ensure_ascii=True, allow_nan=False), _now()),
            )
            # PostgreSQL READ COMMITTED sees the committed winner of the unique-key race.
            # SQLite BEGIN IMMEDIATE serializes writers.
            return self._read(con, job_id), changed.rowcount == 1

    def decide(self, job_id, proposal_id, choice, comment):
        with self.db.transaction(write=True) as con:
            changed = con.execute(
                'UPDATE agent_proposals SET decision_choice=?,decision_comment=?,decided_at=? '
                'WHERE job_id=? AND proposal_id=? AND decision_choice IS NULL',
                (choice, comment, _now(), job_id, proposal_id),
            )
            proposal = self._read(con, job_id)
            if proposal is None or proposal['proposalId'] != proposal_id:
                raise DomainError('proposal_not_found', '')
            decision = proposal['decision']
            if decision['choice'] != choice or decision['comment'] != comment:
                raise DomainError('decision_conflict', '')
            return proposal, changed.rowcount == 1
