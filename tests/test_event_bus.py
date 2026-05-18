import asyncio
import pytest
from streamforge.broker.memory_broker import InMemoryBroker
from streamforge.core.event_bus import EventBus


class TestEventBus:
    @pytest.mark.asyncio
    async def test_publish_subscribe(self):
        broker = InMemoryBroker()
        bus = EventBus(broker=broker)
        received = []

        async def handler(event):
            received.append(event)

        await bus.subscribe("test.topic", handler)
        await bus.publish("test.topic", {"key": "value"})
        await asyncio.sleep(0.05)
        assert len(received) == 1
        assert received[0].payload["key"] == "value"

    @pytest.mark.asyncio
    async def test_multiple_subscribers(self):
        broker = InMemoryBroker()
        bus = EventBus(broker=broker)
        counts = {"a": 0, "b": 0}

        async def handler_a(event):
            counts["a"] += 1

        async def handler_b(event):
            counts["b"] += 1

        await bus.subscribe("shared.topic", handler_a)
        await bus.subscribe("shared.topic", handler_b)
        await bus.publish("shared.topic", {})
        await asyncio.sleep(0.05)
        assert counts["a"] == 1
        assert counts["b"] == 1

    @pytest.mark.asyncio
    async def test_no_crosstalk_between_topics(self):
        broker = InMemoryBroker()
        bus = EventBus(broker=broker)
        received = []

        async def handler(event):
            received.append(event)

        await bus.subscribe("topic.a", handler)
        await bus.publish("topic.b", {"wrong": True})
        await asyncio.sleep(0.05)
        assert len(received) == 0
