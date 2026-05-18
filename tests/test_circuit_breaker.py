import asyncio
import pytest
from streamforge.patterns.circuit_breaker import CircuitBreaker, CircuitBreakerOpen


class TestCircuitBreaker:
    @pytest.mark.asyncio
    async def test_closed_state_allows_calls(self):
        cb = CircuitBreaker(failure_threshold=3, recovery_timeout=1.0)
        assert cb.state == "closed"

        async with cb:
            pass  # should not raise

    @pytest.mark.asyncio
    async def test_opens_after_threshold(self):
        cb = CircuitBreaker(failure_threshold=2, recovery_timeout=1.0)

        for _ in range(2):
            try:
                async with cb:
                    raise RuntimeError("fail")
            except RuntimeError:
                pass

        assert cb.state == "open"

    @pytest.mark.asyncio
    async def test_open_rejects_calls(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=60.0)

        try:
            async with cb:
                raise RuntimeError("fail")
        except RuntimeError:
            pass

        with pytest.raises(CircuitBreakerOpen):
            async with cb:
                pass

    @pytest.mark.asyncio
    async def test_half_open_after_timeout(self):
        cb = CircuitBreaker(failure_threshold=1, recovery_timeout=0.1)

        try:
            async with cb:
                raise RuntimeError("fail")
        except RuntimeError:
            pass

        await asyncio.sleep(0.15)
        assert cb.state == "half_open"

    @pytest.mark.asyncio
    async def test_success_resets_failure_count(self):
        cb = CircuitBreaker(failure_threshold=3, recovery_timeout=1.0)

        try:
            async with cb:
                raise RuntimeError("fail")
        except RuntimeError:
            pass

        async with cb:
            pass  # success

        assert cb.failure_count == 0
