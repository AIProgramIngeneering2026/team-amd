"""Offline recommendation tool: no network, database or state-changing capabilities."""
from pydantic import TypeAdapter

from api.agent_schemas import AgentContext
from core.contracts import Tool, ToolResult


_CONTEXT = TypeAdapter(AgentContext)


class MockAgentTool(Tool):
    def validate(self, parameters):
        _CONTEXT.validate_python(parameters)

    def execute(self, parameters, job_id=None):
        context = _CONTEXT.validate_python(parameters).model_dump()
        if job_id != context['jobId']:
            raise ValueError('Job ID mismatch')
        if context['status'] == 'Failed':
            action, field = 'manual_review', 'errorCode'
            reason = 'Импорт завершился ошибкой; рекомендуется ручная проверка.'
        elif context['recordCount'] == 0:
            action, field = 'review_import_parameters', 'recordCount'
            reason = 'Импорт не содержит записей; рекомендуется проверить период и параметры.'
        else:
            action, field = 'review_processing', 'recordCount'
            reason = 'Импорт содержит записи; можно рассмотреть подсчёт записей.'
        return ToolResult(data={
            'action': action, 'reason': reason,
            'evidence': [{'field': field, 'value': context[field]}],
            'confidence': 0.9,
        })
