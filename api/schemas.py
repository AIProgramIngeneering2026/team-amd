"""HTTP shapes. Aliases preserve the P2/P3 public camelCase contract."""
from typing import Any, Dict, List, Literal, Optional, Union
from typing_extensions import Annotated
from pydantic import BaseModel, ConfigDict, Field, StrictInt, StrictStr


class StrictModel(BaseModel):
    model_config = ConfigDict(extra='forbid', strict=True)


class TimeRange(StrictModel):
    start: StrictStr
    stop: StrictStr


class ImportParameters(StrictModel):
    observatoryId: StrictStr = Field(pattern=r'^[A-Z]{3}$')
    publicationState: Literal['adjusted','definitive','quasi-def','reported','best-avail']
    cadence: Literal['PT1M','PT1S']
    components: Literal['xyzf','hdzf','diff','native']
    timeRange: TimeRange

    def domain(self):
        return dict(observatory_id=self.observatoryId, publication_state=self.publicationState,
                    cadence=self.cadence, components=self.components,
                    start=self.timeRange.start, stop=self.timeRange.stop)


class ProcessParameters(StrictModel):
    rawDatasetId: StrictStr = Field(min_length=1)
    methodId: StrictStr = Field(min_length=1)
    parameters: Dict[str, Any]

    def domain(self):
        return dict(raw_dataset_id=self.rawDatasetId, method_id=self.methodId, parameters=self.parameters)


class ImportRequest(StrictModel):
    operation: Literal['import']
    parameters: ImportParameters


class ProcessRequest(StrictModel):
    operation: Literal['process']
    parameters: ProcessParameters


JobRequest = Annotated[Union[ImportRequest, ProcessRequest], Field(discriminator='operation')]


class QueryRequest(StrictModel):
    datasetKind: Literal['raw','processed']
    datasetId: StrictStr = Field(default=None, min_length=1)
    observatoryId: StrictStr = Field(default=None, min_length=1)
    sourceRawDatasetId: StrictStr = Field(default=None, min_length=1)
    timeRange: TimeRange = None
    limit: StrictInt = Field(default=None, ge=1, le=1000)
    cursor: StrictStr = Field(default=None, min_length=1)

    def domain(self):
        from core.errors import DomainError
        data = self.model_dump(exclude_unset=True)
        mapping = {'datasetKind':'dataset_kind', 'datasetId':'dataset_id', 'observatoryId':'observatory_id',
                   'sourceRawDatasetId':'source_raw_dataset_id', 'timeRange':'time_range'}
        for key, value in data.items():
            if value is None:
                raise DomainError('invalid_query', 'Null is not allowed', {'field': key})
        return {mapping.get(k,k):v for k,v in data.items()}


class HealthResponse(StrictModel):
    ok: Literal[True] = True


class ErrorBody(StrictModel):
    code: str
    message: str
    details: Dict[str, Any]


class ErrorResponse(ErrorBody):
    ok: Literal[False] = False


class JobResponse(StrictModel):
    ok: Literal[True] = True
    jobId: str
    kind: Literal['import','processing']
    status: Literal['Created','Downloading','Processing','Completed','Failed']
    datasetId: Optional[str] = None
    error: Optional[ErrorBody] = None


class DatasetSummary(StrictModel):
    datasetId: str
    datasetKind: Literal['raw','processed']
    observatoryId: Optional[str] = None
    sourceRawDatasetId: Optional[str] = None
    timeRange: Optional[TimeRange] = None
    recordCount: int = Field(ge=0)
    createdAt: str
    provenance: Dict[str, Any]


class DatasetDetail(DatasetSummary):
    ok: Literal[True] = True
    content: Dict[str, Any]


class DatasetPage(StrictModel):
    ok: Literal[True] = True
    items: List[DatasetSummary]
    nextCursor: Optional[str] = None
