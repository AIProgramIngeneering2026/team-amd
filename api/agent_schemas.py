"""P8 contract types; no execution or persistence side effects."""
from datetime import datetime, timedelta
from typing import List, Literal, Optional, Union

from pydantic import Field, StrictInt, StrictStr, field_validator, model_validator
from typing_extensions import Annotated

from api.schemas import StrictModel


Action = Literal['review_processing', 'review_import_parameters', 'manual_review']
EvidenceField = Literal['jobId', 'operation', 'status', 'datasetId', 'recordCount', 'errorCode']
Choice = Literal['accept', 'reject']
ProposalStatus = Literal['Pending', 'Accepted', 'Rejected']
Identifier = Annotated[StrictStr, Field(min_length=1)]
Explanation = Annotated[StrictStr, Field(min_length=1, max_length=1000)]


def _nonblank(value: str) -> str:
    if not value.strip():
        raise ValueError('Text must not be blank')
    return value


def _utc_timestamp(value: str) -> str:
    parsed = datetime.fromisoformat(value[:-1] + '+00:00' if value.endswith('Z') else value)
    if parsed.utcoffset() != timedelta(0) or 'T' not in value:
        raise ValueError('Expected ISO 8601 UTC timestamp')
    return value


class CompletedImportContext(StrictModel):
    jobId: Identifier
    operation: Literal['import']
    status: Literal['Completed']
    datasetId: Identifier
    recordCount: StrictInt = Field(ge=0)


class FailedImportContext(StrictModel):
    jobId: Identifier
    operation: Literal['import']
    status: Literal['Failed']
    errorCode: Identifier


AgentContext = Annotated[
    Union[CompletedImportContext, FailedImportContext], Field(discriminator='status')
]


class AgentEvidence(StrictModel):
    field: EvidenceField
    value: Union[StrictStr, StrictInt]


class AgentAdvice(StrictModel):
    action: Action
    reason: Explanation
    evidence: List[AgentEvidence] = Field(min_length=1, max_length=6)
    confidence: float = Field(ge=0, le=1, allow_inf_nan=False)

    _check_reason = field_validator('reason')(_nonblank)

    @field_validator('confidence', mode='before')
    @classmethod
    def check_numeric(cls, value):
        if type(value) not in (int, float):
            raise ValueError('Confidence must be a number, not a boolean or string')
        return value


class OperatorDecisionRequest(StrictModel):
    choice: Choice
    comment: Explanation

    _check_comment = field_validator('comment')(_nonblank)


class OperatorDecision(OperatorDecisionRequest):
    decidedAt: StrictStr

    _check_time = field_validator('decidedAt')(_utc_timestamp)


class AgentProposal(AgentAdvice):
    proposalId: Identifier
    createdAt: StrictStr
    status: ProposalStatus
    decision: Optional[OperatorDecision]

    _check_time = field_validator('createdAt')(_utc_timestamp)

    @model_validator(mode='after')
    def check_decision(self):
        expected = None if self.status == 'Pending' else (
            'accept' if self.status == 'Accepted' else 'reject'
        )
        actual = None if self.decision is None else self.decision.choice
        if actual != expected:
            raise ValueError('Proposal status and decision disagree')
        return self


class AnalysisResponse(StrictModel):
    ok: Literal[True] = True
    jobId: Identifier
    proposal: Optional[AgentProposal]
