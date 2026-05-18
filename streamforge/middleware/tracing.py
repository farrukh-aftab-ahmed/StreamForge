"""Distributed tracing middleware with correlation ID propagation.

Every inbound request is assigned (or inherits) a correlation ID that is
threaded through all downstream broker messages, HTTP calls, and log entries.
This makes it possible to trace a single user action across an entire
microservice topology.
"""

from __future__ import annotations

import contextvars
import logging
from typing import Any
from uuid import uuid4

import structlog
from starlette.middleware.base import BaseHTTPMiddleware, RequestResponseEndpoint
from starlette.requests import Request
from starlette.responses import Response

logger = logging.getLogger(__name__)

# Context variable that carries the active correlation ID.
_correlation_id_var: contextvars.ContextVar[str] = contextvars.ContextVar(
    "correlation_id", default=""
)

HEADER_CORRELATION_ID = "X-Correlation-ID"
HEADER_REQUEST_ID = "X-Request-ID"
HEADER_SERVICE_NAME = "X-Service-Name"


def get_correlation_id() -> str:
    """Return the current correlation ID or an empty string."""
    return _correlation_id_var.get()


def set_correlation_id(cid: str) -> None:
    """Explicitly set the correlation ID (useful in event handlers)."""
    _correlation_id_var.set(cid)


class TracingMiddleware(BaseHTTPMiddleware):
    """ASGI middleware that manages per-request tracing context.

    * Extracts or generates ``X-Correlation-ID``.
    * Generates a unique ``X-Request-ID``.
    * Binds both IDs into :mod:`structlog` context vars.
    * Injects response headers so upstream callers can correlate.
    """

    def __init__(self, app: Any, service_name: str = "streamforge") -> None:
        super().__init__(app)
        self.service_name = service_name

    async def dispatch(
        self,
        request: Request,
        call_next: RequestResponseEndpoint,
    ) -> Response:
        correlation_id = request.headers.get(HEADER_CORRELATION_ID, uuid4().hex)
        request_id = uuid4().hex

        # Store in contextvars so downstream code can access them.
        _correlation_id_var.set(correlation_id)

        # Bind IDs into structlog so every log line carries them.
        structlog.contextvars.clear_contextvars()
        structlog.contextvars.bind_contextvars(
            correlation_id=correlation_id,
            request_id=request_id,
            service=self.service_name,
            method=request.method,
            path=request.url.path,
        )

        logger.info("Incoming %s %s", request.method, request.url.path)

        response = await call_next(request)

        response.headers[HEADER_CORRELATION_ID] = correlation_id
        response.headers[HEADER_REQUEST_ID] = request_id
        response.headers[HEADER_SERVICE_NAME] = self.service_name

        logger.info(
            "Response %d for %s %s",
            response.status_code,
            request.method,
            request.url.path,
        )

        return response
