"""Retry with exponential backoff, jitter, and configurable policies.

Provides both a decorator and a standalone async helper so that retry logic
can be applied uniformly across event handlers, HTTP clients, and broker
operations.
"""

from __future__ import annotations

import asyncio
import functools
import logging
import random
from typing import Any, Awaitable, Callable, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


async def retry_with_backoff(
    func: Callable[..., Awaitable[T]],
    *args: Any,
    max_attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: bool = True,
    retryable_exceptions: tuple[type[BaseException], ...] = (Exception,),
    on_retry: Callable[[int, BaseException, float], Any] | None = None,
    **kwargs: Any,
) -> T:
    """Execute *func* with exponential backoff.

    Parameters
    ----------
    func:
        Async callable to invoke.
    max_attempts:
        Total attempts (first try + retries).
    base_delay:
        Initial backoff in seconds.
    max_delay:
        Ceiling for computed delay.
    jitter:
        Add random jitter to prevent thundering-herd.
    retryable_exceptions:
        Exception types that trigger a retry.
    on_retry:
        Optional callback ``(attempt, exception, delay)`` invoked before
        each retry sleep.
    """
    last_exc: BaseException | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            return await func(*args, **kwargs)
        except retryable_exceptions as exc:
            last_exc = exc

            if attempt >= max_attempts:
                logger.error(
                    "All %d attempts exhausted for %s: %s",
                    max_attempts,
                    func.__name__,
                    exc,
                )
                raise

            delay = _compute_delay(attempt, base_delay, max_delay, jitter)

            if on_retry is not None:
                on_retry(attempt, exc, delay)

            logger.warning(
                "%s attempt %d/%d failed (%s) — retrying in %.2fs",
                func.__name__,
                attempt,
                max_attempts,
                exc,
                delay,
            )
            await asyncio.sleep(delay)

    # Unreachable, but keeps mypy happy.
    assert last_exc is not None
    raise last_exc


def retry(
    *,
    max_attempts: int = 3,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    jitter: bool = True,
    retryable_exceptions: tuple[type[BaseException], ...] = (Exception,),
) -> Callable[[Callable[..., Awaitable[T]]], Callable[..., Awaitable[T]]]:
    """Decorator form of :func:`retry_with_backoff`."""

    def decorator(func: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
        @functools.wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> T:
            return await retry_with_backoff(
                func,
                *args,
                max_attempts=max_attempts,
                base_delay=base_delay,
                max_delay=max_delay,
                jitter=jitter,
                retryable_exceptions=retryable_exceptions,
                **kwargs,
            )

        return wrapper

    return decorator


def _compute_delay(attempt: int, base: float, maximum: float, jitter: bool) -> float:
    """Exponential backoff: ``base * 2^(attempt-1)`` capped at *maximum*."""
    delay = min(base * (2 ** (attempt - 1)), maximum)
    if jitter:
        delay = delay * (0.5 + random.random() * 0.5)  # noqa: S311
    return delay
