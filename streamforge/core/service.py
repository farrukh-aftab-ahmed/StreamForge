"""Base microservice class with full lifecycle management.

:class:`Microservice` wires together the FastAPI application, event bus,
worker pool, health probes, service discovery registration, and graceful
shutdown into a single cohesive unit.
"""

from __future__ import annotations

import asyncio
import logging
import signal
import time
from contextlib import asynccontextmanager
from enum import Enum
from typing import Any, AsyncIterator, Callable, Optional

import uvicorn
from fastapi import FastAPI

from streamforge.api.health import HealthRouter, ServiceHealth
from streamforge.broker.base import MessageBroker
from streamforge.broker.memory_broker import MemoryBroker
from streamforge.broker.redis_broker import RedisBroker
from streamforge.config.settings import BrokerType, StreamForgeSettings, get_settings
from streamforge.core.event_bus import EventBus
from streamforge.core.worker import WorkerPool
from streamforge.discovery.registry import ServiceRegistry
from streamforge.middleware.logging import configure_logging
from streamforge.middleware.tracing import TracingMiddleware

logger = logging.getLogger(__name__)


class ServiceState(str, Enum):
    CREATED = "created"
    STARTING = "starting"
    RUNNING = "running"
    STOPPING = "stopping"
    STOPPED = "stopped"


class Microservice:
    """Opinionated base class for building event-driven microservices.

    Typical usage::

        svc = Microservice(name="orders", version="1.2.0")

        @svc.on_event("order.placed")
        async def handle_order(msg):
            ...

        svc.run()
    """

    def __init__(
        self,
        name: str | None = None,
        version: str | None = None,
        settings: StreamForgeSettings | None = None,
    ) -> None:
        self._settings = settings or get_settings()
        self._name = name or self._settings.service_name
        self._version = version or self._settings.service_version
        self._state = ServiceState.CREATED
        self._start_time: float = 0.0
        self._shutdown_event = asyncio.Event()

        # Components — created lazily in ``_build``
        self._broker: MessageBroker | None = None
        self._event_bus: EventBus | None = None
        self._worker_pool: WorkerPool | None = None
        self._registry: ServiceRegistry | None = None
        self._app: FastAPI | None = None

        # User-registered hooks
        self._startup_hooks: list[Callable[[], Any]] = []
        self._shutdown_hooks: list[Callable[[], Any]] = []

    # -- properties -----------------------------------------------------------

    @property
    def name(self) -> str:
        return self._name

    @property
    def version(self) -> str:
        return self._version

    @property
    def state(self) -> ServiceState:
        return self._state

    @property
    def uptime_s(self) -> float:
        return time.monotonic() - self._start_time if self._start_time else 0.0

    @property
    def app(self) -> FastAPI:
        if self._app is None:
            self._build()
        assert self._app is not None
        return self._app

    @property
    def event_bus(self) -> EventBus:
        if self._event_bus is None:
            self._build()
        assert self._event_bus is not None
        return self._event_bus

    @property
    def worker_pool(self) -> WorkerPool:
        if self._worker_pool is None:
            self._build()
        assert self._worker_pool is not None
        return self._worker_pool

    # -- decorator helpers ----------------------------------------------------

    def on_event(
        self,
        topic: str,
        *,
        group: str | None = None,
        max_retries: int = 3,
    ) -> Callable[..., Any]:
        """Decorator to register an event handler."""

        def decorator(func: Callable[..., Any]) -> Callable[..., Any]:
            self.event_bus.on(topic, func, group=group, max_retries=max_retries)
            return func

        return decorator

    def on_startup(self, func: Callable[[], Any]) -> Callable[[], Any]:
        self._startup_hooks.append(func)
        return func

    def on_shutdown(self, func: Callable[[], Any]) -> Callable[[], Any]:
        self._shutdown_hooks.append(func)
        return func

    # -- lifecycle ------------------------------------------------------------

    def run(self, **uvicorn_kwargs: Any) -> None:
        """Blocking entry-point — starts the full microservice stack."""
        uvicorn.run(
            self.app,
            host=self._settings.service_host,
            port=self._settings.service_port,
            log_level=self._settings.log_level.value.lower(),
            **uvicorn_kwargs,
        )

    # -- internals ------------------------------------------------------------

    def _build(self) -> None:
        """Wire all framework components together."""
        configure_logging(
            service_name=self._name,
            level=self._settings.log_level.value,
            json_output=self._settings.log_json,
        )

        # Broker
        if self._settings.broker_type == BrokerType.REDIS:
            self._broker = RedisBroker(
                url=self._settings.redis_url,
                max_connections=self._settings.redis_max_connections,
            )
        else:
            self._broker = MemoryBroker()

        # Event bus & workers
        self._event_bus = EventBus(self._broker, service_name=self._name)
        self._worker_pool = WorkerPool(
            self._broker,
            concurrency=self._settings.worker_concurrency,
        )

        # Service registry
        self._registry = ServiceRegistry(broker=self._broker)

        # FastAPI app
        self._app = FastAPI(
            title=self._name,
            version=self._version,
            lifespan=self._lifespan,
        )

        # Middleware
        self._app.add_middleware(TracingMiddleware, service_name=self._name)

        # Health endpoints
        health_router = HealthRouter(self._health_provider)
        self._app.include_router(health_router.router)

    @asynccontextmanager
    async def _lifespan(self, app: FastAPI) -> AsyncIterator[None]:
        """Manage startup and shutdown within the ASGI lifespan."""
        await self._startup()
        try:
            yield
        finally:
            await self._shutdown()

    async def _startup(self) -> None:
        self._state = ServiceState.STARTING
        self._start_time = time.monotonic()
        logger.info("Starting %s v%s ...", self._name, self._version)

        assert self._broker is not None
        await self._broker.connect()
        assert self._event_bus is not None
        await self._event_bus.start()

        if self._settings.discovery_enabled and self._registry is not None:
            await self._registry.register(
                self._name,
                host=self._settings.service_host,
                port=self._settings.service_port,
                metadata={"version": self._version},
                ttl_s=self._settings.discovery_ttl_s,
            )

        for hook in self._startup_hooks:
            await hook() if asyncio.iscoroutinefunction(hook) else hook()

        self._state = ServiceState.RUNNING
        logger.info("%s is ready", self._name)

    async def _shutdown(self) -> None:
        self._state = ServiceState.STOPPING
        logger.info("Shutting down %s (timeout=%.0fs) ...", self._name, self._settings.shutdown_timeout_s)

        for hook in self._shutdown_hooks:
            try:
                await hook() if asyncio.iscoroutinefunction(hook) else hook()
            except Exception:
                logger.exception("Shutdown hook error")

        if self._registry is not None:
            try:
                await self._registry.deregister(self._name)
            except Exception:
                logger.exception("Deregistration failed")

        if self._event_bus is not None:
            await self._event_bus.stop()
        if self._worker_pool is not None:
            await self._worker_pool.stop()
        if self._broker is not None:
            await self._broker.disconnect()

        self._state = ServiceState.STOPPED
        logger.info("%s stopped after %.1fs uptime", self._name, self.uptime_s)

    async def _health_provider(self) -> ServiceHealth:
        broker_ok = False
        if self._broker:
            try:
                broker_ok = await self._broker.health_check()
            except Exception:
                pass

        return ServiceHealth(
            service=self._name,
            version=self._version,
            status="healthy" if self._state == ServiceState.RUNNING and broker_ok else "degraded",
            uptime_s=round(self.uptime_s, 2),
            checks={
                "broker": "ok" if broker_ok else "unavailable",
                "state": self._state.value,
            },
        )
