"""Distributed worker pool for async task processing.

The :class:`WorkerPool` manages a bounded set of concurrent workers that pull
tasks from the message broker.  Back-pressure is applied through an internal
semaphore so that the service never exceeds its declared concurrency limit.
"""

from __future__ import annotations

import asyncio
import logging
import time
from dataclasses import dataclass, field
from typing import Any, Awaitable, Callable, Optional
from uuid import uuid4

from streamforge.broker.base import Message, MessageBroker

logger = logging.getLogger(__name__)

TaskFunc = Callable[..., Awaitable[Any]]


@dataclass
class TaskResult:
    """Outcome of a single task execution."""

    task_id: str
    success: bool
    result: Any = None
    error: Optional[str] = None
    duration_ms: float = 0.0


@dataclass
class WorkerStats:
    """Live statistics for the worker pool."""

    active_workers: int = 0
    completed_tasks: int = 0
    failed_tasks: int = 0
    total_processing_ms: float = 0.0
    uptime_s: float = 0.0


class WorkerPool:
    """Bounded, async worker pool backed by a message broker.

    Example::

        pool = WorkerPool(broker, concurrency=8)
        pool.register("process_order", handle_order)
        await pool.start("tasks", group="order-workers")
    """

    def __init__(
        self,
        broker: MessageBroker,
        concurrency: int = 10,
        *,
        consumer_prefix: str = "worker",
    ) -> None:
        self._broker = broker
        self._concurrency = concurrency
        self._consumer_prefix = consumer_prefix
        self._consumer_id = f"{consumer_prefix}-{uuid4().hex[:8]}"
        self._semaphore = asyncio.Semaphore(concurrency)
        self._handlers: dict[str, TaskFunc] = {}
        self._running = False
        self._task: Optional[asyncio.Task[None]] = None
        self._stats = WorkerStats()
        self._start_time: float = 0.0

    # -- public API -----------------------------------------------------------

    @property
    def stats(self) -> WorkerStats:
        self._stats.uptime_s = time.monotonic() - self._start_time if self._start_time else 0.0
        return self._stats

    def register(self, task_type: str, handler: TaskFunc) -> None:
        """Map *task_type* to an async callable."""
        self._handlers[task_type] = handler
        logger.info("Registered task handler: %s", task_type)

    async def submit(
        self,
        topic: str,
        task_type: str,
        payload: dict[str, Any],
        *,
        correlation_id: Optional[str] = None,
    ) -> str:
        """Submit a task to the broker for asynchronous processing."""
        msg = Message(
            topic=topic,
            payload={"task_type": task_type, **payload},
            correlation_id=correlation_id,
        )
        return await self._broker.publish(topic, msg)

    async def start(self, topic: str, group: str) -> None:
        """Begin consuming tasks from *topic*."""
        self._running = True
        self._start_time = time.monotonic()
        await self._broker.subscribe(topic, group, self._consumer_id)
        self._task = asyncio.create_task(
            self._consume_loop(topic, group),
            name=f"workerpool-{self._consumer_id}",
        )
        logger.info(
            "WorkerPool started (consumer=%s, concurrency=%d)",
            self._consumer_id,
            self._concurrency,
        )

    async def stop(self) -> None:
        """Signal workers to drain and wait for in-flight tasks."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
        logger.info(
            "WorkerPool stopped — completed=%d, failed=%d",
            self._stats.completed_tasks,
            self._stats.failed_tasks,
        )

    # -- internals ------------------------------------------------------------

    async def _consume_loop(self, topic: str, group: str) -> None:
        while self._running:
            try:
                async for msg in self._broker.consume(
                    topic, group, self._consumer_id, count=self._concurrency
                ):
                    await self._semaphore.acquire()
                    asyncio.create_task(self._process(topic, group, msg))
            except asyncio.CancelledError:
                break
            except Exception:
                logger.exception("WorkerPool consume error")
                await asyncio.sleep(1)

    async def _process(self, topic: str, group: str, msg: Message) -> TaskResult:
        task_type = msg.payload.get("task_type", "unknown")
        handler = self._handlers.get(task_type)
        start = time.monotonic()
        result: TaskResult

        try:
            if handler is None:
                raise ValueError(f"No handler registered for task type: {task_type}")

            self._stats.active_workers += 1
            output = await handler(msg.payload)
            duration = (time.monotonic() - start) * 1000

            result = TaskResult(
                task_id=msg.message_id,
                success=True,
                result=output,
                duration_ms=duration,
            )
            self._stats.completed_tasks += 1
            self._stats.total_processing_ms += duration
            await self._broker.acknowledge(topic, group, msg.message_id)
            logger.debug("Task %s completed in %.1fms", msg.message_id, duration)

        except Exception as exc:
            duration = (time.monotonic() - start) * 1000
            result = TaskResult(
                task_id=msg.message_id,
                success=False,
                error=str(exc),
                duration_ms=duration,
            )
            self._stats.failed_tasks += 1
            logger.error("Task %s failed: %s", msg.message_id, exc)

        finally:
            self._stats.active_workers = max(0, self._stats.active_workers - 1)
            self._semaphore.release()

        return result
