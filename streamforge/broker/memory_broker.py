"""In-memory message broker for unit testing and local development.

Messages are stored in plain Python data structures.  Consumer groups are
emulated so that tests exercise the same subscription semantics as the
Redis backend without requiring an external dependency.
"""

from __future__ import annotations

import asyncio
import logging
from collections import defaultdict
from typing import AsyncIterator

from streamforge.broker.base import Message, MessageBroker

logger = logging.getLogger(__name__)


class MemoryBroker(MessageBroker):
    """Lock-free, single-process broker backed by :class:`asyncio.Queue`."""

    def __init__(self) -> None:
        self._queues: dict[str, dict[str, asyncio.Queue[Message]]] = defaultdict(dict)
        self._messages: dict[str, list[Message]] = defaultdict(list)
        self._acknowledged: set[str] = set()
        self._connected = False

    # -- lifecycle ------------------------------------------------------------

    async def connect(self) -> None:
        self._connected = True
        logger.info("MemoryBroker connected")

    async def disconnect(self) -> None:
        self._queues.clear()
        self._messages.clear()
        self._acknowledged.clear()
        self._connected = False
        logger.info("MemoryBroker disconnected")

    # -- core operations ------------------------------------------------------

    async def publish(self, topic: str, message: Message) -> str:
        self._messages[topic].append(message)
        for _consumer, queue in self._queues.get(topic, {}).items():
            await queue.put(message)
        logger.debug("Published %s to %s", message.message_id, topic)
        return message.message_id

    async def subscribe(self, topic: str, group: str, consumer: str) -> None:
        key = f"{group}:{consumer}"
        if key not in self._queues[topic]:
            self._queues[topic][key] = asyncio.Queue()
            logger.info("Consumer %s subscribed to %s (group %s)", consumer, topic, group)

    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        count: int = 10,
        block_ms: int = 100,
    ) -> AsyncIterator[Message]:
        key = f"{group}:{consumer}"
        queue = self._queues[topic].get(key)
        if queue is None:
            return

        fetched = 0
        while fetched < count:
            try:
                msg = await asyncio.wait_for(
                    queue.get(), timeout=block_ms / 1000
                )
                fetched += 1
                yield msg
            except asyncio.TimeoutError:
                break

    async def acknowledge(self, topic: str, group: str, message_id: str) -> None:
        self._acknowledged.add(message_id)

    async def health_check(self) -> bool:
        return self._connected

    # -- test helpers ---------------------------------------------------------

    def published_messages(self, topic: str) -> list[Message]:
        """Return all messages published to *topic* (test utility)."""
        return list(self._messages.get(topic, []))

    def is_acknowledged(self, message_id: str) -> bool:
        return message_id in self._acknowledged
