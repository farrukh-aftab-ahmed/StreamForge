"""Abstract message broker interface.

All broker implementations must subclass :class:`MessageBroker` so that the
framework can swap backends (Redis, Kafka, in-memory) without changing
application code.
"""

from __future__ import annotations

import abc
from dataclasses import dataclass, field
from datetime import datetime, timezone
from typing import Any, AsyncIterator, Optional
from uuid import uuid4


@dataclass(frozen=True, slots=True)
class Message:
    """Immutable envelope that flows through the broker."""

    topic: str
    payload: dict[str, Any]
    message_id: str = field(default_factory=lambda: uuid4().hex)
    timestamp: str = field(
        default_factory=lambda: datetime.now(timezone.utc).isoformat()
    )
    correlation_id: Optional[str] = None
    reply_to: Optional[str] = None
    headers: dict[str, str] = field(default_factory=dict)

    def to_dict(self) -> dict[str, Any]:
        return {
            "message_id": self.message_id,
            "topic": self.topic,
            "payload": self.payload,
            "timestamp": self.timestamp,
            "correlation_id": self.correlation_id,
            "reply_to": self.reply_to,
            "headers": self.headers,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> Message:
        return cls(
            topic=data["topic"],
            payload=data["payload"],
            message_id=data.get("message_id", uuid4().hex),
            timestamp=data.get("timestamp", datetime.now(timezone.utc).isoformat()),
            correlation_id=data.get("correlation_id"),
            reply_to=data.get("reply_to"),
            headers=data.get("headers", {}),
        )


class MessageBroker(abc.ABC):
    """Contract that every broker backend must fulfil."""

    @abc.abstractmethod
    async def connect(self) -> None:
        """Establish connection to the broker."""

    @abc.abstractmethod
    async def disconnect(self) -> None:
        """Gracefully tear down the connection."""

    @abc.abstractmethod
    async def publish(self, topic: str, message: Message) -> str:
        """Publish a message and return the broker-assigned ID."""

    @abc.abstractmethod
    async def subscribe(
        self,
        topic: str,
        group: str,
        consumer: str,
    ) -> None:
        """Register a consumer within a consumer group for *topic*."""

    @abc.abstractmethod
    async def consume(
        self,
        topic: str,
        group: str,
        consumer: str,
        *,
        count: int = 10,
        block_ms: int = 100,
    ) -> AsyncIterator[Message]:
        """Yield pending messages from the broker."""
        # The ``yield`` in the body is needed so that Python treats concrete
        # implementations as async generators.
        yield  # type: ignore[misc]

    @abc.abstractmethod
    async def acknowledge(self, topic: str, group: str, message_id: str) -> None:
        """Acknowledge successful processing of a message."""

    @abc.abstractmethod
    async def health_check(self) -> bool:
        """Return ``True`` when the broker connection is healthy."""
