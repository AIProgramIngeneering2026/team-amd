import os
from contextlib import asynccontextmanager
from typing import Union
from fastapi import FastAPI, Header
from typing_extensions import Annotated
from core.dispatcher import Dispatcher
from core.errors import DomainError
from core.job import JobState
from core.registry import Registry
from storage.database import Database
from storage.postgres import PostgresDatabase
from storage.repositories import SqlJobRepository, SqlDatasetRepository
from storage.unit_of_work import SqlUnitOfWork
from tools.import_tool import HttpImportTool, ImportTool
from tools.processing_tool import ProcessingTool
from tools.query_tool import QueryTool
from api.errors import RESPONSES, error_body, install_handlers
from api.schemas import JobRequest, JobResponse, QueryRequest, DatasetDetail, DatasetPage, HealthResponse
from api.source import DemoSource
from api.hapi_http import HapiHttpSource


def public_dataset(data):
    mapping = {'dataset_id':'datasetId','dataset_kind':'datasetKind','observatory_id':'observatoryId',
               'source_raw_dataset_id':'sourceRawDatasetId','time_range':'timeRange','record_count':'recordCount',
               'created_at':'createdAt'}
    return {mapping.get(k,k):v for k,v in data.items()}


def public_job(job, initial=False):
    body = {'ok':True,'jobId':job.id,'kind':'import' if job.kind.value == 'import' else 'processing',
            'status':'Created' if initial else job.state.value}
    if not initial:
        if job.dataset_id is not None:
            body['datasetId'] = job.dataset_id
        if job.error is not None:
            body['error'] = error_body(job.error)[1]
    return body


def create_app(db_path=None, source=None, *, database_url=None):
    if db_path is not None and database_url is not None:
        raise ValueError("Select either a SQLite path or a PostgreSQL URL")
    if db_path is not None:
        db = Database(db_path)
    else:
        dsn = database_url if database_url is not None else os.environ.get("AMD_DATABASE_URL")
        db = PostgresDatabase(dsn) if dsn else Database(os.environ.get("AMD_DB", "amd.sqlite3"))
    jobs = SqlJobRepository(db)
    datasets = SqlDatasetRepository(db, jobs)
    registry = Registry()
    if source is None:
        hapi_url = os.environ.get('AMD_HAPI_BASE_URL')
        source = HapiHttpSource(hapi_url) if hapi_url else DemoSource()
    import_tool = HttpImportTool if isinstance(source, HapiHttpSource) else ImportTool
    registry.register('import', import_tool(source, datasets))
    registry.register('process', ProcessingTool(datasets))
    registry.register('query', QueryTool(datasets))
    dispatcher = Dispatcher(registry,jobs,unit_of_work=SqlUnitOfWork(db,jobs))

    @asynccontextmanager
    async def lifespan(app):
        db.migrate()
        dispatcher.recover_interrupted_jobs()
        yield

    app = FastAPI(title='AMD Geomagnetic API',version='1.0.0',lifespan=lifespan,debug=False)
    app.state.db, app.state.jobs, app.state.datasets = db,jobs,datasets
    app.state.dispatcher = dispatcher
    install_handlers(app)

    @app.get('/health', response_model=HealthResponse, responses=RESPONSES)
    def health():
        return {'ok':True}

    @app.post('/v1/jobs', status_code=201, response_model=JobResponse,
              response_model_exclude_none=True, responses=RESPONSES)
    def create_job(body: JobRequest, idempotency_key: Annotated[str, Header(alias='Idempotency-Key', min_length=1,max_length=256)]):
        job = dispatcher.dispatch(body.operation, body.parameters.domain(), idempotency_key)
        return public_job(job, initial=True)

    @app.get('/v1/jobs/{jobId}', response_model=JobResponse,
             response_model_exclude_none=True, responses=RESPONSES)
    def job_status(jobId: str):
        return public_job(dispatcher.get_job(jobId))

    @app.get('/v1/jobs/{jobId}/result', response_model=DatasetDetail, responses=RESPONSES)
    def job_result(jobId: str):
        job = dispatcher.get_job(jobId)
        if job.state == JobState.FAILED:
            raise job.error
        if job.state != JobState.COMPLETED:
            raise DomainError('result_not_ready','Result not ready')
        result = dispatcher.dispatch('query', {'dataset_kind':'raw' if job.kind.value=='import' else 'processed',
                                               'dataset_id':job.dataset_id})
        return {'ok':True, **public_dataset(result.data)}

    @app.post('/v1/datasets/query', response_model=Union[DatasetDetail,DatasetPage], responses=RESPONSES)
    def query(body: QueryRequest):
        result = dispatcher.dispatch('query',body.domain()).data
        if 'items' in result:
            return {'ok':True,'items':[public_dataset(d) for d in result['items']], 'nextCursor':result['next_cursor']}
        return {'ok':True, **public_dataset(result)}

    return app


app = create_app()
