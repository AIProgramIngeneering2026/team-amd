import os
from concurrent.futures import ThreadPoolExecutor

import anyio
from contextlib import asynccontextmanager
from typing import Union
from fastapi import FastAPI, Header, Request
from typing_extensions import Annotated
from core.dispatcher import Dispatcher
from core.errors import DomainError
from core.events import configure_events, emit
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
from api.agent_service import AgentService
from api.agent_schemas import AnalysisResponse, OperatorDecisionRequest
from storage.agent_proposals import SqlAgentProposalRepository
from tools.agent_tool import MockAgentTool
from api.hapi_http import HapiHttpSource
from api.request_context import CorrelationMiddleware


READINESS_TIMEOUT = 3.0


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


def create_app(db_path=None, source=None, *, database_url=None, background_jobs=None, agent_tool=None):
    if db_path is not None and database_url is not None:
        raise ValueError("Select either a SQLite path or a PostgreSQL URL")
    if db_path is not None:
        db = Database(db_path)
    else:
        dsn = database_url if database_url is not None else os.environ.get("AMD_DATABASE_URL")
        db = PostgresDatabase(dsn) if dsn else Database(os.environ.get("AMD_DB", "amd.sqlite3"))
    if background_jobs is None:
        mode = os.environ.get("AMD_BACKGROUND_JOBS", "0")
        if mode not in ("0", "1"):
            raise ValueError("AMD_BACKGROUND_JOBS must be 0 or 1")
        background_jobs = mode == "1"
    jobs = SqlJobRepository(db)
    datasets = SqlDatasetRepository(db, jobs)
    proposals = SqlAgentProposalRepository(db)
    agent = AgentService(jobs, datasets, proposals, MockAgentTool() if agent_tool is None else agent_tool)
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
        configure_events()
        try:
            db.migrate()
            dispatcher.recover_interrupted_jobs()
        except Exception:
            emit("service.startup.failed", outcome="failed", error_code="storage_error")
            raise RuntimeError("Service storage initialization failed") from None
        executor = ThreadPoolExecutor(max_workers=4, thread_name_prefix="amd-job") if background_jobs else None
        dispatcher.set_executor(executor)
        try:
            yield
        finally:
            if executor is not None:
                # The event loop must stay alive while background HAPI calls finish.
                await anyio.to_thread.run_sync(executor.shutdown)
            dispatcher.set_executor(None)

    app = FastAPI(title='AMD Geomagnetic API',version='1.0.0',lifespan=lifespan,debug=False)
    app.state.db, app.state.jobs, app.state.datasets = db,jobs,datasets
    app.state.dispatcher = dispatcher
    app.state.agent = agent
    install_handlers(app)
    app.add_middleware(CorrelationMiddleware)

    @app.get('/health', response_model=HealthResponse, responses=RESPONSES)
    def health():
        return {'ok':True}

    @app.get('/health/live', response_model=HealthResponse, responses=RESPONSES)
    def liveness():
        return {'ok': True}

    @app.get('/health/ready', response_model=HealthResponse, responses=RESPONSES)
    async def readiness():
        try:
            with anyio.fail_after(READINESS_TIMEOUT):
                await db.check_ready()
        except Exception:
            emit("service.readiness.failed", outcome="failed", error_code="database_unavailable")
            raise DomainError("database_unavailable", "") from None
        return {'ok': True}

    @app.post('/v1/jobs', status_code=201, response_model=JobResponse,
              response_model_exclude_none=True, responses=RESPONSES)
    def create_job(body: JobRequest, request: Request,
                   idempotency_key: Annotated[str, Header(alias='Idempotency-Key', min_length=1,max_length=256)]):
        request.state.operation = body.operation
        job = dispatcher.dispatch(body.operation, body.parameters.domain(), idempotency_key)
        request.state.job_id = job.id
        return public_job(job, initial=True)

    @app.get('/v1/jobs/{jobId}', response_model=JobResponse,
             response_model_exclude_none=True, responses=RESPONSES)
    def job_status(jobId: str, request: Request):
        job = dispatcher.get_job(jobId)
        request.state.job_id = job.id
        request.state.operation = job.kind.value
        return public_job(job)

    @app.get('/v1/jobs/{jobId}/result', response_model=DatasetDetail, responses=RESPONSES)
    def job_result(jobId: str, request: Request):
        job = dispatcher.get_job(jobId)
        request.state.job_id = job.id
        request.state.operation = job.kind.value
        if job.state == JobState.FAILED:
            raise job.error
        if job.state != JobState.COMPLETED:
            raise DomainError('result_not_ready','Result not ready')
        result = dispatcher.dispatch('query', {'dataset_kind':'raw' if job.kind.value=='import' else 'processed',
                                               'dataset_id':job.dataset_id})
        return {'ok':True, **public_dataset(result.data)}

    @app.post('/v1/datasets/query', response_model=Union[DatasetDetail,DatasetPage], responses=RESPONSES)
    def query(body: QueryRequest, request: Request):
        request.state.operation = "query"
        result = dispatcher.dispatch('query',body.domain()).data
        if 'items' in result:
            return {'ok':True,'items':[public_dataset(d) for d in result['items']], 'nextCursor':result['next_cursor']}
        return {'ok':True, **public_dataset(result)}

    async def require_empty_body(request):
        # Disallow caller-supplied context, including a JSON body.
        async for chunk in request.stream():
            if chunk:
                raise DomainError('invalid_parameters', '')

    @app.post('/v1/jobs/{jobId}/analysis', response_model=AnalysisResponse, responses=RESPONSES)
    async def analyze_job(jobId: str, request: Request):
        request.state.job_id = jobId
        await require_empty_body(request)
        return await agent.analyze(jobId)

    @app.get('/v1/jobs/{jobId}/analysis', response_model=AnalysisResponse, responses=RESPONSES)
    async def read_analysis(jobId: str, request: Request):
        request.state.job_id = jobId
        await require_empty_body(request)
        return await anyio.to_thread.run_sync(agent.read, jobId)

    @app.post('/v1/jobs/{jobId}/analysis/{proposalId}/decision',
              response_model=AnalysisResponse, responses=RESPONSES)
    def decide_analysis(jobId: str, proposalId: str, body: OperatorDecisionRequest, request: Request):
        request.state.job_id = jobId
        return agent.decide(jobId, proposalId, body)

    return app


app = create_app()
