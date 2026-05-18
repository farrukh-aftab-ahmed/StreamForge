"""StreamForge - Production-ready event-driven microservices framework."""

from streamforge.core.event_bus import EventBus
from streamforge.core.service import Microservice
from streamforge.core.worker import WorkerPool
from streamforge.patterns.circuit_breaker import CircuitBreaker
from streamforge.patterns.retry import retry_with_backoff
from streamforge.patterns.saga import Saga, SagaStep

__version__ = "0.4.0"
__all__ = [
    "Microservice",
    "EventBus",
    "WorkerPool",
    "CircuitBreaker",
    "Saga",
    "SagaStep",
    "retry_with_backoff",
]
