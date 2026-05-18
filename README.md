# StreamForge

[![Python 3.10+](https://img.shields.io/badge/python-3.10%2B-blue.svg)](https://www.python.org/)
[![FastAPI](https://img.shields.io/badge/FastAPI-0.104%2B-009688.svg)](https://fastapi.tiangolo.com/)
[![Redis](https://img.shields.io/badge/Redis-Streams-DC382D.svg)](https://redis.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](LICENSE)

**Production-ready event-driven microservices framework built on FastAPI.**

StreamForge provides the building blocks for resilient, observable, event-driven microservices — so you can focus on business logic instead of distributed-systems plumbing.

---

## Architecture

```
┌──────────────────────────────────────────────────────────┐
│                     StreamForge                          │
│                                                          │
│  ┌─────────────┐   ┌──────────────┐   ┌──────────────┐  │
│  │  Service A   │──▶│  Event Bus   │──▶│  Service B   │  │
│  │  (Producer)  │   │              │   │  (Consumer)  │  │
│  └──────┬──────┘   │  ┌────────┐  │   └──────┬──────┘  │
│         │          │  │ Redis  │  │          │          │
│  ┌──────▼──────┐   │  │Streams │  │   ┌──────▼──────┐  │
│  │   Worker    │   │  └────────┘  │   │   Worker    │  │
│  │   Pool      │   └──────────────┘   │   Pool      │  │
│  └─────────────┘                      └─────────────┘  │
│                                                          │
│  ┌─────────────────────────────────────────────────────┐ │
│  │              Cross-Cutting Concerns                  │ │
│  │  Circuit Breaker │ Retry │ Saga │ Tracing │ Logging │ │
│  └─────────────────────────────────────────────────────┘ │
│                                                          │
│  ┌──────────────┐   ┌──────────────┐   ┌──────────────┐ │
│  │   Service    │   │    Health     │   │  Structured  │ │
│  │  Discovery   │   │    Probes     │   │   Logging    │ │
│  └──────────────┘   └──────────────┘   └──────────────┘ │
└──────────────────────────────────────────────────────────┘
```

## Features

### Core Framework
- **Base Microservice** — Lifecycle management, graceful shutdown, signal handling
- **Event Bus** — Publish/subscribe with topic routing and consumer groups
- **Worker Pool** — Async distributed task processing with concurrency control

### Message Brokers
- **Redis Streams** — Production broker with consumer groups and acknowledgment
- **In-Memory** — Zero-dependency broker for unit testing

### Resilience Patterns
- **Circuit Breaker** — Closed → Open → Half-Open state machine with configurable thresholds
- **Retry** — Exponential backoff with jitter and max-attempt limits
- **Saga** — Distributed transaction coordination with compensation rollback

### Observability
- **Structured Logging** — JSON-formatted logs with correlation IDs
- **Distributed Tracing** — Request correlation across service boundaries
- **Health Probes** — Liveness and readiness endpoints for Kubernetes

### Service Discovery
- **Registry** — Service registration, heartbeat, and lookup

---

## Quick Start

```bash
pip install -r requirements.txt
```

### Define a Service

```python
from streamforge.core.service import Microservice
from streamforge.broker.redis_broker import RedisBroker

service = Microservice(
    name="order-service",
    broker=RedisBroker(redis_url="redis://localhost:6379"),
)

@service.on_event("order.created")
async def handle_order(event):
    print(f"Processing order: {event.payload}")
    await service.publish("order.processed", {"order_id": event.payload["id"]})

if __name__ == "__main__":
    service.run(host="0.0.0.0", port=8001)
```

### Run with Docker Compose

```bash
cd examples
docker-compose up
```

---

## Resilience Patterns

### Circuit Breaker

```python
from streamforge.patterns.circuit_breaker import CircuitBreaker

breaker = CircuitBreaker(failure_threshold=5, recovery_timeout=30.0)

async with breaker:
    result = await call_external_service()
```

### Retry with Backoff

```python
from streamforge.patterns.retry import retry

@retry(max_attempts=3, base_delay=1.0, exponential=True)
async def unreliable_operation():
    ...
```

### Saga (Distributed Transactions)

```python
from streamforge.patterns.saga import Saga, SagaStep

saga = Saga(steps=[
    SagaStep(action=reserve_inventory, compensate=release_inventory),
    SagaStep(action=charge_payment, compensate=refund_payment),
    SagaStep(action=ship_order, compensate=cancel_shipment),
])
result = await saga.execute(context={"order_id": "ORD-123"})
```

---

## Project Structure

```
streamforge/
├── core/
│   ├── service.py          # Base microservice with lifecycle management
│   ├── event_bus.py         # Pub/sub event bus abstraction
│   └── worker.py            # Async worker pool
├── broker/
│   ├── base.py              # Abstract broker interface
│   ├── redis_broker.py      # Redis Streams implementation
│   └── memory_broker.py     # In-memory broker for testing
├── patterns/
│   ├── circuit_breaker.py   # Circuit breaker state machine
│   ├── retry.py             # Retry with exponential backoff
│   └── saga.py              # Saga pattern for distributed transactions
├── middleware/
│   ├── logging.py           # Structured JSON logging
│   └── tracing.py           # Distributed tracing with correlation IDs
├── discovery/
│   └── registry.py          # Service discovery registry
├── api/
│   └── health.py            # Health check endpoints
└── config/
    └── settings.py          # Framework configuration
```

---

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `SERVICE_NAME` | `"streamforge"` | Service identifier |
| `REDIS_URL` | `"redis://localhost:6379"` | Redis connection URL |
| `LOG_LEVEL` | `"INFO"` | Logging level |
| `HEALTH_PORT` | `8000` | Health endpoint port |
| `WORKER_CONCURRENCY` | `4` | Worker pool size |
| `CB_FAILURE_THRESHOLD` | `5` | Circuit breaker failure threshold |
| `CB_RECOVERY_TIMEOUT` | `30.0` | Circuit breaker recovery timeout (seconds) |

---

## Author

**Farrukh Aftab Ahmed** — Senior Software Designer & Technical Lead  
Specializing in distributed systems, event-driven architectures, and real-time processing pipelines.

## License

[MIT](LICENSE)
