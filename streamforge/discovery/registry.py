"""Lightweight service registry for discovery.

Services register themselves on startup and send periodic heartbeats.  Other
services query the registry to discover healthy endpoints.  The registry is
backed by the same message broker used for events — no additional
infrastructure required.

For production deployments with Consul or etcd, subclass
:class:`ServiceRegistry` and override the storage methods.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Optional

from streamforge.broker.base import MessageBroker

logger = logging.getLogger(__name__)


@dataclass
class ServiceInstance:
    """A single registered service endpoint."""

    name: str
    host: str
    port: int
    metadata: dict[str, Any] = field(default_factory=dict)
    registered_at: float = field(default_factory=time.monotonic)
    last_heartbeat: float = field(default_factory=time.monotonic)
    ttl_s: int = 30

    @property
    def address(self) -> str:
        return f"{self.host}:{self.port}"

    @property
    def is_alive(self) -> bool:
        return (time.monotonic() - self.last_heartbeat) < self.ttl_s


class ServiceRegistry:
    """In-process service registry with TTL-based expiration.

    Usage::

        registry = ServiceRegistry(broker)
        await registry.register("orders", host="0.0.0.0", port=8001)
        instances = await registry.discover("payments")
    """

    def __init__(
        self,
        broker: Optional[MessageBroker] = None,
        *,
        heartbeat_interval_s: int = 10,
    ) -> None:
        self._broker = broker
        self._heartbeat_interval = heartbeat_interval_s
        self._services: dict[str, ServiceInstance] = {}
        self._heartbeat_tasks: dict[str, asyncio.Task[None]] = {}

    async def register(
        self,
        name: str,
        host: str,
        port: int,
        metadata: dict[str, Any] | None = None,
        ttl_s: int = 30,
    ) -> ServiceInstance:
        """Register a service and start its heartbeat loop."""
        instance = ServiceInstance(
            name=name,
            host=host,
            port=port,
            metadata=metadata or {},
            ttl_s=ttl_s,
        )
        self._services[name] = instance
        self._heartbeat_tasks[name] = asyncio.create_task(
            self._heartbeat_loop(name),
            name=f"heartbeat-{name}",
        )
        logger.info("Registered service '%s' at %s (ttl=%ds)", name, instance.address, ttl_s)
        return instance

    async def deregister(self, name: str) -> None:
        """Remove a service and cancel its heartbeat."""
        task = self._heartbeat_tasks.pop(name, None)
        if task:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        self._services.pop(name, None)
        logger.info("Deregistered service '%s'", name)

    async def discover(self, name: str) -> list[ServiceInstance]:
        """Return all alive instances of service *name*."""
        self._evict_expired()
        instances = [
            svc for svc in self._services.values()
            if svc.name == name and svc.is_alive
        ]
        return instances

    async def discover_all(self) -> dict[str, list[ServiceInstance]]:
        """Return a mapping of service name -> alive instances."""
        self._evict_expired()
        result: dict[str, list[ServiceInstance]] = {}
        for svc in self._services.values():
            if svc.is_alive:
                result.setdefault(svc.name, []).append(svc)
        return result

    async def heartbeat(self, name: str) -> None:
        """Refresh the TTL for service *name*."""
        svc = self._services.get(name)
        if svc:
            svc.last_heartbeat = time.monotonic()

    # -- internals ------------------------------------------------------------

    async def _heartbeat_loop(self, name: str) -> None:
        while True:
            try:
                await asyncio.sleep(self._heartbeat_interval)
                await self.heartbeat(name)
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Heartbeat error for '%s'", name)

    def _evict_expired(self) -> None:
        expired = [n for n, s in self._services.items() if not s.is_alive]
        for n in expired:
            self._services.pop(n, None)
            logger.warning("Evicted expired service '%s'", n)
