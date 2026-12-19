"""Assign server-generated request identifiers and propagate the AnyIO loop token."""
from contextvars import ContextVar
from uuid import uuid4

from anyio.lowlevel import current_token
from starlette.datastructures import MutableHeaders

from api.errors import error_response
from core.errors import DomainError
from core.events import correlation_id, emit


request_loop_token = ContextVar("request_loop_token", default=None)


class CorrelationMiddleware:
    def __init__(self, app):
        self.app = app

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        request_id = uuid4().hex
        correlation_reset = correlation_id.set(request_id)
        loop_reset = request_loop_token.set(current_token())
        state = scope.setdefault("state", {})
        status = None

        async def send_response(message):
            nonlocal status
            if message["type"] == "http.response.start":
                status = message["status"]
                MutableHeaders(scope=message)["X-Correlation-ID"] = request_id
            await send(message)

        try:
            emit("http.request.started")
            await self.app(scope, receive, send_response)
        except Exception:
            # Keep driver and application exceptions out of server traceback logs.
            if status is not None:
                raise RuntimeError("HTTP response failed") from None
            await error_response(DomainError("internal_error", ""))(scope, receive, send_response)
        finally:
            try:
                emit("http.request.finished", job_id=state.get("job_id"),
                     operation=state.get("operation"), status_code=status,
                     outcome="failed" if status is None or status >= 400 else "completed")
            finally:
                request_loop_token.reset(loop_reset)
                correlation_id.reset(correlation_reset)
