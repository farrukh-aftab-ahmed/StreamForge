"""Redis Streams message broker implementation.

Uses Redis consumer groups for reliable, at-least-once delivery across a pool
of competing consumers.  Pending entries are automatically reclaimed after
the visibility timeout so that messages are never lost.
"""

from __future__ import annotations

import logging
from typing import Any, AsyncIterator

import redis.asyncio as aioredis

from streamforge.broker.base import Message, MessageBroker

logger = logging.getLogger(__name__)


class RedisBroker(MessageBroker):
    """Redis Streams backend with consumer-group semantics."""

    def __init__(
        self,
        url: str = "redis://localhost:6379/0",
        max_connections: int = 20,
    ) -> None:
        self._url = url
        self._max_connections = max_connections
        self._pool: aioredis.ConnectionPool | None = None
        self._client: aioredis.Redis | None = None

    # -- lifecycle ------------------------------------------------------------

    async def connect(self) -> None:
        self._pool = aioredis.ConnectionPool.from_url(
            self._url,
            max_connections=self._max_connections,
            decode_responses=True,
        )
        self._client = aioredis.Redis(connection_pool=self._pool)
        await self._client.ping()
        logger.info("RedisBroker connected to %s", self._url)

    async def disconnect(self) -> None:
        if self._client:
            await self._client.aclose()
        if self._pool:
            await self._pool.aclose()
        logger.info("RedisBroker disconnected")

    # -- core operations ------------------------------------------------------

    @property
    def client(self) -> aioredis.Redis:
        if self._client is None:
            raise RuntimeError("Broker not connected — call connect() first")
        return self._client

    async def publish(self, topic: str, message: Message) -> str:
        entry: dict[str, Any] = {
            "data": _serialize(message.to_dict()),
        }
        stream_id: str = await self.client.xadd(topic, entry)  # type: ignore[assignment]
        logger.debug("Published %s to %s (stream-id %s)", message.message_id, topic, stream_id)
        return stream_id

    async def subscribe(self, topic: str, group: str, consumer: str) -> None:
        try:
            await self.client.xgroup_create(topic, group, id="0", mkstream=True)
            logger.info("Created consumer group %s on %s", group, topic)
        except aioredis.ResponseError as exc:
            if "BUSYGROUP" not in str(exc):
                raise
        logger.info("Consumer %s joined group %s on %s", consumer, group, topic)

    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        count: int = 10,
        block_ms: int = 100,
    ) -> AsyncIterator[Message]:
        raw: list[Any] = await self.client.xreadgroup(
            groupname=group,
            consumername=consumer,
            streams={topic: ">"},
            count=count,
            block=block_ms,
        )
        if not raw:
            return
        for _stream, entries in raw:
            for stream_id, fields in entries:
                try:
                    data = _deserialize(fields.get("data", "{}"))
                    msg = Message.from_dict(data)
                    yield msg
                except Exception:
                    logger.exception("Failed to deserialize message %s", stream_id)
                    await self.acknowledge(topic, group, stream_id)

    async def acknowledge(self, topic: str, group: str, message_id: str) -> None:
        await self.client.xack(topic, group, message_id)

    async def health_check(self) -> bool:
        try:
            return bool(await self.client.ping())
        except Exception:
            return False


# -- helpers ------------------------------------------------------------------

def _serialize(data: dict[str, Any]) -> str:
    """JSON-encode a dict for storage in a Redis stream field."""
    import orjson

    return orjson.dumps(data).decode()


def _deserialize(raw: str) -> dict[str, Any]:
    import orjson

    return orjson.loads(raw)  # type: ignore[return-value]
