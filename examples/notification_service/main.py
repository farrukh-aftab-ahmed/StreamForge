"""Example notification microservice built with StreamForge."""

from __future__ import annotations

import logging

from streamforge.core.service import Microservice
from streamforge.broker.redis_broker import RedisBroker

logger = logging.getLogger(__name__)

broker = RedisBroker(redis_url="redis://localhost:6379")
service = Microservice(name="notification-service", broker=broker, port=8002)


@service.on_event("order.confirmed")
async def notify_order_confirmed(event):
    order_id = event.payload.get("order_id")
    logger.info(f"Sending confirmation email for order {order_id}")
    await send_email(
        subject=f"Order {order_id} Confirmed",
        body=f"Your order {order_id} has been confirmed and is being processed.",
    )


@service.on_event("order.refund_requested")
async def notify_refund(event):
    order_id = event.payload.get("order_id")
    logger.info(f"Sending refund notification for order {order_id}")
    await send_email(
        subject=f"Refund Initiated - Order {order_id}",
        body=f"A refund has been initiated for order {order_id}.",
    )


async def send_email(subject: str, body: str):
    logger.info(f"[EMAIL] {subject}: {body}")


if __name__ == "__main__":
    service.run(host="0.0.0.0", port=8002)
