from typing import Protocol, ContextManager
from core.job import Job, JobState


class JobUnitOfWork(Protocol):
    def transaction(self) -> ContextManager:
        ...

    def save_state(self, job: Job, previous: JobState) -> None:
        ...
