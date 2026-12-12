from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Any, Callable, Dict, Optional

from core.job import JobKind


@dataclass
class ToolResult:
    data: Dict[str, Any]
    dataset_id: Optional[str] = None


class Tool(ABC):
    job_kind: Optional[JobKind] = None

    @abstractmethod
    def validate(self, parameters: Dict[str, Any]) -> None:
        """Check operation parameters before creating a Job."""
        pass

    def prepare_execution(
        self, parameters: Dict[str, Any], job_id: str
    ) -> Callable[[], ToolResult]:
        """Prepare outside the write transaction and return the write-phase callable."""
        return lambda: self.execute(parameters, job_id=job_id)

    @abstractmethod
    def execute(
        self,
        parameters: Dict[str, Any],
        job_id: Optional[str] = None,
    ) -> ToolResult:
        """Execute the operation and return its result."""
        pass
