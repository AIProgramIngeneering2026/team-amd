from copy import deepcopy
from contextlib import nullcontext
from contextvars import copy_context
from typing import Any, Dict, Optional, Union
from core.contracts import Tool, ToolResult
from core.errors import DomainError
from core.events import emit, job_context
from core.job import Job, JobState
from core.registry import Registry
from core.repository import JobRepository

class Dispatcher:

    def __init__(
        self,
        registry: Registry,
        repository: JobRepository,
        executor=None,
        unit_of_work=None,
    ):
        self._registry = registry
        self._repository = repository
        self._executor = executor
        self._uow = unit_of_work

    def set_executor(self, executor):
        self._executor = executor

    def dispatch(
        self,
        operation: str,
        parameters: Dict[str, Any],
        idempotency_key: Optional[str] = None,
    ) -> Union[Job, ToolResult]:

        tool = self._registry.get(operation)

        if not isinstance(parameters, dict):
            raise DomainError(
                "invalid_parameters",
                "Parameters must be an object",
                {"field": "parameters"},
            )

        parameters = deepcopy(parameters)

        # Проверка повторного запроса до валидации Tool.
        if tool.job_kind is not None:
            existing = self._repository.find_existing(
                operation,
                idempotency_key,
                parameters,
            )

            if existing is not None:
                emit("job.replayed", job_id=existing.id, operation=existing.kind.value, outcome="replayed")
                return existing

        tool.validate(parameters)

        # Синхронная операция без создания Job.
        if tool.job_kind is None:
            try:
                result = tool.execute(parameters)

                if not isinstance(result, ToolResult):
                    raise DomainError(
                        "internal_error",
                        "Tool returned an invalid result",
                    )

                return result

            except DomainError:
                raise

            except Exception:
                raise DomainError(
                    "internal_error",
                    "Tool execution failed",
                ) from None

        # Операция с созданием Job.
        # Повторная атомарная проверка ключа защищает
        # от одновременного создания одинаковых заданий.
        job, created = self._repository.get_or_create(
            operation=operation,
            idempotency_key=idempotency_key,
            parameters=parameters,
            kind=tool.job_kind,
        )

        if not created:
            emit("job.replayed", job_id=job.id, operation=job.kind.value, outcome="replayed")
            return job

        emit("job.accepted", job_id=job.id, operation=job.kind.value, outcome="accepted")
        if self._executor is None:
            self._execute_job(job, tool, parameters)
        else:
            try:
                self._executor.submit(
                    copy_context().run,
                    self._execute_job,
                    job,
                    tool,
                    parameters,
                )
            except Exception:
                self._fail(job, DomainError("internal_error", "Unable to schedule Job"))

        return self._repository.get(job.id) if self._uow else job

    def _save(self, job, previous):
        if self._uow:
            self._uow.save_state(job, previous)

    def _fail(self, job, error):
        try:
            if self._uow:
                job = self._repository.get(job.id)
            previous = job.state
            job.fail(error)
            self._save(job, previous)
        except Exception:
            emit("job.persistence_failed", job_id=job.id, operation=job.kind.value,
                 outcome="failed", error_code="storage_error")
            raise
        emit("job.finished", job_id=job.id, operation=job.kind.value,
             outcome="failed", error_code=error.code)

    def _execute_job(
        self,
        job: Job,
        tool: Tool,
        parameters: Dict[str, Any],
    ) -> None:

        with job_context(job.id, job.kind.value):
            previous = job.state
            job.start()
            try:
                self._save(job, previous)
                emit("job.started", outcome="started")
                prepare = getattr(tool, "prepare_execution", None)
                execute = (
                    Tool.prepare_execution(tool, parameters, job.id)
                    if prepare is None else prepare(parameters, job.id)
                )
                with self._uow.transaction() if self._uow else nullcontext():
                    result = execute()
                    if (not isinstance(result, ToolResult)
                            or not isinstance(result.dataset_id, str)
                            or not result.dataset_id.strip()):
                        raise DomainError("internal_error", "Tool returned no valid dataset ID")
                    previous = job.state
                    job.complete(result.dataset_id)
                    self._save(job, previous)
            except DomainError as error:
                self._fail(job, error)
            except Exception:
                self._fail(job, DomainError("internal_error", "Tool execution failed"))
            else:
                # Successful outcome is recorded after the outer transaction commits.
                emit("job.finished", outcome="completed")

    def get_job(self, job_id: str) -> Job:
        return self._repository.get(job_id)

    def recover_interrupted_jobs(self) -> int:
        """
        Восстановление незавершённых заданий.

        Вызывается при запуске приложения,
        до начала выполнения новых заданий.
        """

        recovered = 0

        for job in self._repository.all():

            previous = job.state
            if job.state == JobState.CREATED:
                job.fail(
                    DomainError(
                        "job_interrupted",
                        "Job was interrupted before execution",
                    )
                )
                self._save(job, previous)
                recovered += 1
                emit("job.recovered", job_id=job.id, operation=job.kind.value,
                     outcome="recovered", error_code="job_interrupted")

            elif job.state in {
                JobState.DOWNLOADING,
                JobState.PROCESSING,
            }:
                job.interrupt()
                self._save(job, previous)
                recovered += 1
                emit("job.recovered", job_id=job.id, operation=job.kind.value,
                     outcome="recovered", error_code="job_interrupted")

        return recovered
