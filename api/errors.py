from fastapi.exceptions import RequestValidationError
from starlette.exceptions import HTTPException
from fastapi.responses import JSONResponse
from core.errors import DomainError
from api.schemas import ErrorResponse

# Never serialize exceptions or user-controlled input into the error envelope.
ERRORS = {
    'analysis_unsupported_operation': (422, 'Analysis is supported only for import Jobs'),
    'proposal_not_found': (404, 'Proposal not found'),
    'decision_conflict': (409, 'A different decision already exists'),
    'agent_invalid_response': (502, 'Invalid agent response'),
    'agent_timeout': (503, 'Agent timed out'),
    'job_not_found': (404, 'Job not found'),
    'dataset_not_found': (404, 'Dataset not found'),
    'raw_dataset_not_found': (404, 'Raw dataset not found'),
    'dataset_unavailable': (404, 'Source dataset unavailable'),
    'invalid_job_transition': (409, 'Invalid Job transition'),
    'result_not_ready': (409, 'Job result is not ready'),
    'job_interrupted': (409, 'Job interrupted'),
    'idempotency_conflict': (422, 'Key already used with different parameters'),
    'unknown_operation': (422, 'Unknown operation'),
    'invalid_parameters': (422, 'Invalid request parameters'),
    'invalid_import_request': (422, 'Invalid import parameters'),
    'invalid_processing_request': (422, 'Invalid processing parameters'),
    'invalid_query': (422, 'Invalid query parameters'),
    'method_not_supported': (422, 'Method not supported'),
    'processing_input_invalid': (422, 'Invalid processing input'),
    'intermagnet_request_rejected': (422, 'Source rejected the request'),
    'intermagnet_invalid_response': (502, 'Invalid response from source'),
    'intermagnet_unavailable': (503, 'Source unavailable'),
    'database_unavailable': (503, 'Database unavailable'),
    'processing_failed': (500, 'Processing failed'),
    'storage_error': (500, 'Storage failure'),
    'internal_error': (500, 'Internal service error'),
    'not_found': (404, 'Route not found'),
    'method_not_allowed': (405, 'Method not allowed'),
    'http_error': (400, 'HTTP request failed'),
}
SAFE_FIELDS = {'operation','parameters','observatory_id','publication_state','cadence','components',
               'start','stop','time_range','time_range.start','time_range.stop','raw_dataset_id','method_id',
               'dataset_id','dataset_kind','source_raw_dataset_id','limit','cursor','idempotency_key',
               'Idempotency-Key','observatoryId','publicationState','rawDatasetId','methodId','datasetKind',
               'datasetId','sourceRawDatasetId','timeRange','body','header','jobId','status'}


def error_body(error):
    code = error.code if isinstance(error.code,str) and error.code in ERRORS else 'internal_error'
    status, message = ERRORS[code]
    field = error.details.get('field') if isinstance(error.details,dict) else None
    details = {'field': field} if status < 500 and isinstance(field,str) and field in SAFE_FIELDS else {}
    return status, {'code':code,'message':message,'details':details}


def error_response(error):
    status, body = error_body(error)
    return JSONResponse(status_code=status, content={'ok':False, **body})


RESPONSES = {status: {'model':ErrorResponse,'description':'Error'} for status in (400,404,405,409,422,500,502,503)}


def install_handlers(app):
    @app.exception_handler(DomainError)
    async def domain_handler(request, exc):
        return error_response(exc)

    @app.exception_handler(RequestValidationError)
    async def validation_handler(request, exc):
        first = exc.errors()[0] if exc.errors() else {}
        loc = first.get('loc', ())
        field = loc[-1] if loc and isinstance(loc[-1],str) else 'body'
        if isinstance(field,str) and field.lower() == 'idempotency-key':
            field = 'Idempotency-Key'
        if first.get('type') == 'union_tag_invalid':
            return error_response(DomainError('unknown_operation','',{'field':'operation'}))
        return error_response(DomainError('invalid_parameters','',{'field':field}))

    @app.exception_handler(HTTPException)
    async def http_handler(request, exc):
        code = {404:'not_found',405:'method_not_allowed'}.get(exc.status_code,'http_error')
        _, body = error_body(DomainError(code,''))
        return JSONResponse(status_code=exc.status_code, content={'ok':False, **body}, headers=exc.headers)

    @app.exception_handler(Exception)
    async def unknown_handler(request, exc):
        return error_response(DomainError('internal_error',''))
