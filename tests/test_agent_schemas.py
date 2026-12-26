import unittest

from pydantic import TypeAdapter, ValidationError

from api.agent_schemas import (
    AgentAdvice, AgentContext, AgentProposal, AnalysisResponse, OperatorDecisionRequest,
)


CONTEXT = dict(jobId='job-1', operation='import', status='Completed',
               datasetId='dataset-1', recordCount=2)
FAILED = dict(jobId='job-2', operation='import', status='Failed',
              errorCode='intermagnet_invalid_response')
ADVICE = dict(action='review_processing', reason='Check records',
              evidence=[dict(field='recordCount', value=2)], confidence=0.9)
TIME = '2026-12-26T10:00:00Z'
DECISION = dict(choice='accept', comment=' Checked. ', decidedAt=TIME)
PROPOSAL = dict(ADVICE, proposalId='proposal-1', createdAt=TIME,
                status='Pending', decision=None)


class TestAgentSchemas(unittest.TestCase):
    def test_context_variants_and_allowlist(self):
        adapter = TypeAdapter(AgentContext)
        for context in (CONTEXT, FAILED, dict(CONTEXT, recordCount=0)):
            self.assertEqual(adapter.validate_python(context).model_dump(), context)
        invalid = [
            dict(CONTEXT, status='Created'), dict(CONTEXT, operation='process'),
            dict(CONTEXT, recordCount=-1), dict(CONTEXT, recordCount=True),
            dict(CONTEXT, recordCount='2'), dict(CONTEXT, errorCode='bad'),
            dict(FAILED, datasetId='d'), dict(FAILED, token='private'),
            dict(FAILED, errorCode=''), dict(CONTEXT, jobId=''),
            {k: v for k, v in CONTEXT.items() if k != 'datasetId'},
        ]
        for case in invalid:
            with self.subTest(case=case), self.assertRaises(ValidationError):
                adapter.validate_python(case)

    def test_advice_round_trip(self):
        self.assertEqual(AgentAdvice.model_validate(ADVICE).model_dump(), ADVICE)
        for confidence in (0, 1, 0.5):
            self.assertEqual(AgentAdvice.model_validate(
                dict(ADVICE, confidence=confidence)).confidence, confidence)

    def test_invalid_advice(self):
        invalid = [
            dict(action='execute'), dict(reason=''), dict(reason=' \t\n'),
            dict(reason='a' * 1001), dict(evidence=[]),
            dict(evidence=[ADVICE['evidence'][0]] * 7),
            dict(evidence=[dict(field='token', value='x')]),
            dict(evidence=[dict(field='recordCount', value=True)]),
            dict(evidence=[dict(field='recordCount', value=2.0)]),
            dict(evidence=[dict(field='recordCount', value=2, extra=0)]),
            dict(confidence=-0.1), dict(confidence=1.1),
            dict(confidence=True), dict(confidence='0.9'),
            dict(confidence=float('nan')), dict(confidence=float('inf')),
            dict(decision='accept'), dict(status='Completed'), dict(actor='operator'),
        ]
        for change in invalid:
            with self.subTest(change=change), self.assertRaises(ValidationError):
                AgentAdvice.model_validate(dict(ADVICE, **change))

    def test_operator_request_is_separate_and_preserves_comment(self):
        request = dict(choice='accept', comment=' Checked. ')
        self.assertEqual(OperatorDecisionRequest.model_validate(request).model_dump(), request)
        for change in (dict(choice='approve'), dict(comment='  '),
                       dict(comment='a' * 1001), dict(decidedAt=TIME),
                       dict(status='Accepted'), dict(comment=123)):
            with self.subTest(change=change), self.assertRaises(ValidationError):
                OperatorDecisionRequest.model_validate(dict(request, **change))

    def test_response_variants(self):
        for proposal in (None, PROPOSAL,
                         dict(PROPOSAL, status='Accepted', decision=DECISION),
                         dict(PROPOSAL, status='Rejected', decision=dict(DECISION, choice='reject'))):
            response = dict(ok=True, jobId='job-1', proposal=proposal)
            self.assertEqual(AnalysisResponse.model_validate(response).model_dump(), response)
        with self.assertRaises(ValidationError):
            AnalysisResponse.model_validate(dict(jobId='job-1'))

    def test_inconsistent_decision_or_timestamp(self):
        invalid = [
            dict(status='Accepted'), dict(status='Rejected', decision=DECISION),
            dict(decision=DECISION), dict(createdAt='2026-12-26T10:00:00'),
            dict(createdAt='2026-12-26T10:00:00+05:00'),
            dict(createdAt='not-a-time'),
            dict(status='Accepted', decision=dict(DECISION, decidedAt='2026-12-26')),
        ]
        for change in invalid:
            with self.subTest(change=change), self.assertRaises(ValidationError):
                AgentProposal.model_validate(dict(PROPOSAL, **change))
        self.assertEqual(AgentProposal.model_validate(
            dict(PROPOSAL, createdAt='2026-12-26T10:00:00+00:00')).createdAt,
            '2026-12-26T10:00:00+00:00')
