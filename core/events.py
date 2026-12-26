"""Structured application events with an explicit, data-free field set."""
import json
import logging
import sys
from contextlib import contextmanager
from contextvars import ContextVar
from datetime import datetime, timezone
from uuid import UUID


correlation_id = ContextVar("correlation_id", default=None)
_job = ContextVar("job_context", default=(None, None))
_logger = logging.getLogger("amd.events")
_logger.addHandler(logging.NullHandler())

_OPERATIONS = {"import", "process", "query"}
_ERROR_CODES = {
    "internal_error", "storage_error", "invalid_job_transition", "job_interrupted",
    "invalid_parameters", "invalid_import_request", "invalid_processing_request",
    "invalid_query", "unknown_operation", "operation_already_registered", "idempotency_conflict",
    "job_not_found", "dataset_not_found", "raw_dataset_not_found", "dataset_unavailable",
    "result_not_ready", "method_not_supported", "processing_input_invalid", "processing_failed",
    "intermagnet_request_rejected", "intermagnet_invalid_response", "intermagnet_unavailable",
    "database_unavailable", "analysis_unsupported_operation", "proposal_not_found",
    "decision_conflict", "agent_invalid_response", "agent_timeout",
}
_OUTCOMES = {"started", "completed", "failed", "replayed", "accepted", "recovered"}


def configure_events():
    if all(isinstance(handler, logging.NullHandler) for handler in _logger.handlers):
        handler = logging.StreamHandler(sys.stdout)
        handler.setFormatter(logging.Formatter("%(message)s"))
        _logger.handlers = [handler]
    _logger.setLevel(logging.INFO)
    _logger.propagate = False


@contextmanager
def job_context(job_id, operation):
    reset = _job.set((job_id, operation))
    try:
        yield
    finally:
        _job.reset(reset)


def emit(event, *, job_id=None, operation=None, outcome=None, error_code=None,
         status_code=None, attempt=None, proposal_id=None, decision=None):
    current_job, current_operation = _job.get()
    job_id = job_id if job_id is not None else current_job
    operation = operation if operation is not None else current_operation
    level = logging.WARNING if outcome == "failed" else logging.INFO
    fields = {
        "time": datetime.now(timezone.utc).isoformat(),
        "level": logging.getLevelName(level),
        "event": event,
    }
    request_id = correlation_id.get()
    if request_id is not None:
        fields["correlation_id"] = request_id
    if isinstance(job_id, str):
        try:
            fields["job_id"] = str(UUID(job_id))
        except ValueError:
            pass
    if isinstance(proposal_id, str):
        try:
            fields["proposal_id"] = str(UUID(proposal_id))
        except ValueError:
            pass
    if decision in ("accept", "reject"):
        fields["decision"] = decision
    if operation in _OPERATIONS:
        fields["operation"] = operation
    if outcome in _OUTCOMES:
        fields["outcome"] = outcome
    if error_code is not None:
        fields["error_code"] = (
            error_code if isinstance(error_code, str) and error_code in _ERROR_CODES else "internal_error"
        )
    if type(status_code) is int:
        fields["status_code"] = status_code
    if type(attempt) is int:
        fields["attempt"] = attempt
    _logger.log(level, json.dumps(fields, separators=(",", ":")))
