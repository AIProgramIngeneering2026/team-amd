"""Read-only context, bounded mock execution, validation and persistence."""
from threading import BoundedSemaphore

import anyio
from pydantic import TypeAdapter

from api.agent_schemas import AgentAdvice, AgentContext, AgentProposal, AnalysisResponse
from api.errors import ERRORS
from core.contracts import ToolResult
from core.errors import DomainError
from core.job import JobKind, JobState


_CONTEXT = TypeAdapter(AgentContext)
AGENT_TIMEOUT = 2.0


def _storage(call, *args):
    try:
        return call(*args)
    except DomainError:
        raise
    except Exception:
        raise DomainError('storage_error', '') from None


class AgentService:
    def __init__(self, jobs, datasets, proposals, tool):
        self.jobs, self.datasets, self.proposals, self.tool = jobs, datasets, proposals, tool
        # Abandoned synchronous calls cannot be killed safely. Bound actual concurrent work
        # even after the waiting HTTP request has timed out.
        self._slots = BoundedSemaphore(4)

    def _job(self, job_id):
        job = _storage(self.jobs.get, job_id)
        if job.kind != JobKind.IMPORT:
            raise DomainError('analysis_unsupported_operation', '')
        return job

    def _context(self, job):
        if job.state not in (JobState.COMPLETED, JobState.FAILED):
            raise DomainError('result_not_ready', '')
        context = {'jobId': job.id, 'operation': 'import', 'status': job.state.value}
        if job.state == JobState.COMPLETED:
            dataset = _storage(self.datasets.get, job.dataset_id)
            context.update(datasetId=dataset.dataset_id, recordCount=dataset.record_count)
        else:
            code = job.error.code
            context['errorCode'] = code if isinstance(code, str) and code in ERRORS else 'internal_error'
        return _CONTEXT.validate_python(context).model_dump()

    def _response(self, job_id, proposal):
        try:
            return AnalysisResponse(jobId=job_id, proposal=(
                None if proposal is None else AgentProposal.model_validate(proposal)
            ))
        except Exception:
            raise DomainError('storage_error', '') from None

    def read(self, job_id):
        self._job(job_id)
        return self._response(job_id, _storage(self.proposals.get, job_id))

    def _run(self, context):
        if not self._slots.acquire(blocking=False):
            raise TimeoutError()
        try:
            parameters = dict(context)
            self.tool.validate(parameters)
            return self.tool.execute(parameters, job_id=context['jobId'])
        finally:
            self._slots.release()

    @staticmethod
    def _validate(result, context):
        if not isinstance(result, ToolResult) or result.dataset_id is not None:
            raise ValueError('Invalid tool result')
        data = result.data
        if type(data) is not dict or type(data.get('evidence')) is not list:
            raise ValueError('Expected raw structured data')
        if any(type(item) is not dict for item in data['evidence']):
            raise ValueError('Expected evidence objects')
        advice = AgentAdvice.model_validate(data)
        field = 'errorCode' if context['status'] == 'Failed' else 'recordCount'
        expected = ('manual_review' if field == 'errorCode' else
                    'review_processing' if context[field] > 0 else 'review_import_parameters')
        if advice.action != expected:
            raise ValueError('Action inconsistent with context')
        for item in advice.evidence:
            if (item.field not in context or type(item.value) is not type(context[item.field])
                    or item.value != context[item.field]):
                raise ValueError('Evidence inconsistent with context')
        if field not in {item.field for item in advice.evidence}:
            raise ValueError('Required evidence missing')
        # Check that the advice can be returned as UTF-8 JSON.
        advice.reason.encode('utf-8')
        return advice.model_dump()

    def _prepare(self, job_id):
        job = self._job(job_id)
        if job.state not in (JobState.COMPLETED, JobState.FAILED):
            raise DomainError('result_not_ready', '')
        existing = _storage(self.proposals.get, job_id)
        if existing is not None:
            return existing, None
        return None, _storage(self._context, job)

    async def analyze(self, job_id):
        existing, context = await anyio.to_thread.run_sync(self._prepare, job_id)
        if existing is not None:
            return self._response(job_id, existing)
        try:
            with anyio.fail_after(AGENT_TIMEOUT):
                result = await anyio.to_thread.run_sync(self._run, context, abandon_on_cancel=True)
            advice = self._validate(result, context)
        except TimeoutError:
            raise DomainError('agent_timeout', '') from None
        except Exception:
            raise DomainError('agent_invalid_response', '') from None
        # A timed-out worker has no repository access and cannot reach this write phase.
        proposal = await anyio.to_thread.run_sync(_storage, self.proposals.save, job_id, advice)
        return self._response(job_id, proposal)

    def decide(self, job_id, proposal_id, body):
        self._job(job_id)
        try:
            body.comment.encode('utf-8')
            if '\x00' in body.comment:
                raise ValueError('NUL is unsupported by PostgreSQL text')
        except ValueError:
            raise DomainError('invalid_parameters', '') from None
        proposal = _storage(self.proposals.decide, job_id, proposal_id, body.choice, body.comment)
        return self._response(job_id, proposal)
