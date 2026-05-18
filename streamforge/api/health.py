"""Health check and readiness probe endpoints.

Exposes ``/health``, ``/health/live``, and ``/health/ready`` following the
conventions used by Kubernetes liveness and readiness probes.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable

from fastapi import APIRouter, Response
from pydantic import BaseModel


class HealthResponse(BaseModel):
    """Serialization model for health endpoint responses."""

    service: str
    version: str
    status: str
    uptime_s: float
    checks: dict[str, str] = {}


@dataclass
class ServiceHealth:
    """Container passed from the service to the health router."""

    service: str
    version: str
    status: str  # "healthy" | "degraded" | "unhealthy"
    uptime_s: float = 0.0
    checks: dict[str, str] = field(default_factory=dict)


HealthProvider = Callable[[], Awaitable[ServiceHealth]]


class HealthRouter:
    """Configurable health-check router.

    The caller supplies a *provider* coroutine that returns the current
    :class:`ServiceHealth`.  This keeps probe logic decoupled from the
    HTTP layer.
    """

    def __init__(self, provider: HealthProvider) -> None:
        self._provider = provider
        self.router = APIRouter(tags=["health"])
        self._register_routes()

    def _register_routes(self) -> None:
        @self.router.get("/health", response_model=HealthResponse)
        async def health() -> HealthResponse:
            h = await self._provider()
            return HealthResponse(
                service=h.service,
                version=h.version,
                status=h.status,
                uptime_s=h.uptime_s,
                checks=h.checks,
            )

        @self.router.get("/health/live")
        async def liveness() -> dict[str, str]:
            return {"status": "alive"}

        @self.router.get("/health/ready")
        async def readiness(response: Response) -> dict[str, Any]:
            h = await self._provider()
            if h.status != "healthy":
                response.status_code = 503
                return {"status": h.status, "checks": h.checks}
            return {"status": "ready"}
