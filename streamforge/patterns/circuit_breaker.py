"""Circuit breaker pattern for fault-tolerant remote calls.

Implements the classic three-state model:

* **Closed** — requests pass through; failures are counted.
* **Open** — requests are rejected immediately (fail-fast).
* **Half-Open** — a limited number of probe requests are allowed to test recovery.

Thread-safe via :class:`asyncio.Lock`.
"""

from __future__ import annotations

import asyncio
import logging
import time
from enum import Enum
from typing import Any, Awaitable, Callable, Optional, TypeVar

logger = logging.getLogger(__name__)

T = TypeVar("T")


class CircuitState(str, Enum):
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"


class CircuitBreakerError(Exception):
    """Raised when the circuit is open and the call is rejected."""

    def __init__(self, name: str, state: CircuitState, retry_after: float) -> None:
        self.name = name
        self.state = state
        self.retry_after = retry_after
        super().__init__(
            f"Circuit '{name}' is {state.value} — retry after {retry_after:.1f}s"
        )


class CircuitBreaker:
    """Async-safe circuit breaker.

    Usage::

        cb = CircuitBreaker("payment-api", failure_threshold=5)

        result = await cb.call(make_payment, order_id=123)
        # or use as a decorator
        @cb
        async def make_payment(order_id: int): ...
    """

    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout: float = 30.0,
        half_open_max_calls: int = 3,
        excluded_exceptions: tuple[type[BaseException], ...] = (),
    ) -> None:
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = recovery_timeout
        self.half_open_max_calls = half_open_max_calls
        self.excluded_exceptions = excluded_exceptions

        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._half_open_calls = 0
        self._last_failure_time: float = 0.0
        self._lock = asyncio.Lock()

    # -- properties -----------------------------------------------------------

    @property
    def state(self) -> CircuitState:
        if self._state == CircuitState.OPEN and self._should_attempt_reset():
            return CircuitState.HALF_OPEN
        return self._state

    @property
    def failure_count(self) -> int:
        return self._failure_count

    # -- public API -----------------------------------------------------------

    async def call(self, func: Callable[..., Awaitable[T]], *args: Any, **kwargs: Any) -> T:
        """Execute *func* through the circuit breaker."""
        async with self._lock:
            self._maybe_transition()
            current = self._state

            if current == CircuitState.OPEN:
                retry_after = self._retry_after()
                raise CircuitBreakerError(self.name, current, retry_after)

            if current == CircuitState.HALF_OPEN and self._half_open_calls >= self.half_open_max_calls:
                raise CircuitBreakerError(self.name, current, self._retry_after())

            if current == CircuitState.HALF_OPEN:
                self._half_open_calls += 1

        # Execute outside the lock so we don't serialize all calls.
        try:
            result = await func(*args, **kwargs)
        except Exception as exc:
            if not isinstance(exc, self.excluded_exceptions):
                await self._record_failure()
            raise
        else:
            await self._record_success()
            return result

    def __call__(self, func: Callable[..., Awaitable[T]]) -> Callable[..., Awaitable[T]]:
        """Use the circuit breaker as a decorator."""

        async def wrapper(*args: Any, **kwargs: Any) -> T:
            return await self.call(func, *args, **kwargs)

        wrapper.__name__ = func.__name__
        wrapper.__doc__ = func.__doc__
        return wrapper

    async def reset(self) -> None:
        """Manually reset the circuit to closed."""
        async with self._lock:
            self._to_closed()

    def snapshot(self) -> dict[str, Any]:
        """Return a JSON-serializable snapshot of the breaker state."""
        return {
            "name": self.name,
            "state": self.state.value,
            "failure_count": self._failure_count,
            "success_count": self._success_count,
            "failure_threshold": self.failure_threshold,
            "recovery_timeout": self.recovery_timeout,
        }

    # -- state transitions ----------------------------------------------------

    def _maybe_transition(self) -> None:
        if self._state == CircuitState.OPEN and self._should_attempt_reset():
            self._to_half_open()

    async def _record_failure(self) -> None:
        async with self._lock:
            self._failure_count += 1
            self._last_failure_time = time.monotonic()
            logger.warning(
                "Circuit '%s' failure %d/%d",
                self.name,
                self._failure_count,
                self.failure_threshold,
            )
            if self._state == CircuitState.HALF_OPEN:
                self._to_open()
            elif self._failure_count >= self.failure_threshold:
                self._to_open()

    async def _record_success(self) -> None:
        async with self._lock:
            self._success_count += 1
            if self._state == CircuitState.HALF_OPEN:
                self._half_open_calls -= 1
                if self._half_open_calls <= 0:
                    self._to_closed()

    def _to_open(self) -> None:
        prev = self._state
        self._state = CircuitState.OPEN
        logger.error("Circuit '%s' OPENED (was %s, failures=%d)", self.name, prev.value, self._failure_count)

    def _to_half_open(self) -> None:
        self._state = CircuitState.HALF_OPEN
        self._half_open_calls = 0
        logger.info("Circuit '%s' entering HALF-OPEN", self.name)

    def _to_closed(self) -> None:
        self._state = CircuitState.CLOSED
        self._failure_count = 0
        self._half_open_calls = 0
        logger.info("Circuit '%s' CLOSED (recovered)", self.name)

    def _should_attempt_reset(self) -> bool:
        return (time.monotonic() - self._last_failure_time) >= self.recovery_timeout

    def _retry_after(self) -> float:
        elapsed = time.monotonic() - self._last_failure_time
        return max(0.0, self.recovery_timeout - elapsed)
