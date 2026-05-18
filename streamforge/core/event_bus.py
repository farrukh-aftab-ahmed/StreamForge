"""High-level event bus that decouples producers from consumers.

The :class:`EventBus` wraps any :class:`MessageBroker` implementation and
provides a convenient publish/subscribe API with typed event handlers,
automatic deserialization, and dead-letter support.
"""

from __future__ import annotations

import asyncio
import logging
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional

from streamforge.broker.base import Message, MessageBroker

logger = logging.getLogger(__name__)

EventHandler = Callable[[Message], Awaitable[None]]


@dataclass
class Subscription:
    """Metadata about a registered event handler."""

    topic: str
    group: str
    consumer: str
    handler: EventHandler
    max_retries: int = 3


class EventBus:
    """Broker-agnostic publish/subscribe event bus.

    Usage::

        bus = EventBus(broker=redis_broker, service_name="orders")
        bus.on("order.created", handle_order_created)
        await bus.start()
    """

    def __init__(
        self,
        broker: MessageBroker,
        service_name: str = "default",
        *,
        dead_letter_topic: str = "__dead_letter__",
    ) -> None:
        self._broker = broker
        self._service_name = service_name
        self._dead_letter_topic = dead_letter_topic
        self._subscriptions: list[Subscription] = []
        self._handlers: dict[str, list[Subscription]] = {}
        self._running = False
        self._tasks: list[asyncio.Task[None]] = []

    # -- public API -----------------------------------------------------------

    @property
    def broker(self) -> MessageBroker:
        return self._broker

    def on(
        self,
        topic: str,
        handler: EventHandler,
        *,
        group: Optional[str] = None,
        consumer: Optional[str] = None,
        max_retries: int = 3,
    ) -> None:
        """Register *handler* for events on *topic*."""
        sub = Subscription(
            topic=topic,
            group=group or self._service_name,
            consumer=consumer or f"{self._service_name}-0",
            handler=handler,
            max_retries=max_retries,
        )
        self._subscriptions.append(sub)
        self._handlers.setdefault(topic, []).append(sub)
        logger.info("Registered handler %s for topic %s", handler.__name__, topic)

    async def emit(
        self,
        topic: str,
        payload: dict[str, Any],
        *,
        correlation_id: Optional[str] = None,
        headers: Optional[dict[str, str]] = None,
    ) -> str:
        """Publish an event and return the broker message ID."""
        msg = Message(
            topic=topic,
            payload=payload,
            correlation_id=correlation_id,
            headers=headers or {},
        )
        return await self._broker.publish(topic, msg)

    async def start(self) -> None:
        """Subscribe to all registered topics and begin consuming."""
        self._running = True
        for sub in self._subscriptions:
            await self._broker.subscribe(sub.topic, sub.group, sub.consumer)
            task = asyncio.create_task(
                self._consume_loop(sub),
                name=f"eventbus-{sub.topic}-{sub.consumer}",
            )
            self._tasks.append(task)
        logger.info("EventBus started with %d subscription(s)", len(self._subscriptions))

    async def stop(self) -> None:
        """Stop all consumer loops gracefully."""
        self._running = False
        for task in self._tasks:
            task.cancel()
        await asyncio.gather(*self._tasks, return_exceptions=True)
        self._tasks.clear()
        logger.info("EventBus stopped")

    # -- internals ------------------------------------------------------------

    async def _consume_loop(self, sub: Subscription) -> None:
        retries: dict[str, int] = {}
        while self._running:
            try:
                async for msg in self._broker.consume(
                    sub.topic, sub.group, sub.consumer
                ):
                    try:
                        await sub.handler(msg)
                        await self._broker.acknowledge(sub.topic, sub.group, msg.message_id)
                        retries.pop(msg.message_id, None)
                    except Exception:
                        count = retries.get(msg.message_id, 0) + 1
                        retries[msg.message_id] = count
                        if count >= sub.max_retries:
                            logger.error(
                                "Handler %s failed %d times for %s — sending to DLQ",
                                sub.handler.__name__,
                                count,
                                msg.message_id,
                            )
                            await self._broker.publish(self._dead_letter_topic, msg)
                            await self._broker.acknowledge(
                                sub.topic, sub.group, msg.message_id
                            )
                            retries.pop(msg.message_id, None)
                        else:
                            logger.warning(
                                "Handler %s failed for %s (attempt %d/%d)",
                                sub.handler.__name__,
                                msg.message_id,
                                count,
                                sub.max_retries,
                            )
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("Consumer loop error for %s", sub.topic)
                await asyncio.sleep(1)
