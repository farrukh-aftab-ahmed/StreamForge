"""Example order processing microservice built with StreamForge."""

from __future__ import annotations

import asyncio
import logging

from streamforge.core.service import Microservice
from streamforge.broker.redis_broker import RedisBroker
from streamforge.patterns.circuit_breaker import CircuitBreaker

logger = logging.getLogger(__name__)

broker = RedisBroker(redis_url="redis://localhost:6379")
service = Microservice(name="order-service", broker=broker, port=8001)
payment_breaker = CircuitBreaker(failure_threshold=3, recovery_timeout=15.0)


@service.on_event("order.created")
async def handle_order_created(event):
    order_id = event.payload.get("order_id")
    logger.info(f"Processing new order: {order_id}")

    async with payment_breaker:
        await simulate_payment(order_id)

    await service.publish("order.confirmed", {
        "order_id": order_id,
        "status": "confirmed",
    })
    logger.info(f"Order {order_id} confirmed")


@service.on_event("order.cancelled")
async def handle_order_cancelled(event):
    order_id = event.payload.get("order_id")
    logger.info(f"Cancelling order: {order_id}")
    await service.publish("order.refund_requested", {"order_id": order_id})


async def simulate_payment(order_id: str):
    await asyncio.sleep(0.1)
    logger.info(f"Payment processed for {order_id}")


if __name__ == "__main__":
    service.run(host="0.0.0.0", port=8001)
