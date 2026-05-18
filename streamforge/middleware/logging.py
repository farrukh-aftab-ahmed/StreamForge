"""Structured JSON logging with contextual fields.

Configures :mod:`structlog` to emit machine-readable JSON logs enriched with
service name, timestamp, log level, and correlation IDs from the current
tracing context.
"""

from __future__ import annotations

import logging
import sys
from typing import Any

import structlog


def configure_logging(
    service_name: str = "streamforge",
    level: str = "INFO",
    json_output: bool = True,
) -> None:
    """Set up structured logging for the entire process.

    Call once during service startup.  Subsequent calls are idempotent.
    """
    shared_processors: list[structlog.types.Processor] = [
        structlog.contextvars.merge_contextvars,
        structlog.stdlib.add_log_level,
        structlog.stdlib.add_logger_name,
        structlog.processors.TimeStamper(fmt="iso"),
        structlog.processors.StackInfoRenderer(),
        structlog.processors.UnicodeDecoder(),
        _add_service_name(service_name),
    ]

    if json_output:
        renderer: structlog.types.Processor = structlog.processors.JSONRenderer()
    else:
        renderer = structlog.dev.ConsoleRenderer(colors=True)

    structlog.configure(
        processors=[
            *shared_processors,
            structlog.stdlib.ProcessorFormatter.wrap_for_formatter,
        ],
        logger_factory=structlog.stdlib.LoggerFactory(),
        wrapper_class=structlog.stdlib.BoundLogger,
        cache_logger_on_first_use=True,
    )

    formatter = structlog.stdlib.ProcessorFormatter(
        processors=[
            structlog.stdlib.ProcessorFormatter.remove_processors_meta,
            renderer,
        ],
    )

    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(formatter)

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(getattr(logging, level.upper(), logging.INFO))


def _add_service_name(service_name: str) -> structlog.types.Processor:
    """Return a processor that injects the service name into every event."""

    def processor(
        logger: Any,
        method_name: str,
        event_dict: dict[str, Any],
    ) -> dict[str, Any]:
        event_dict["service"] = service_name
        return event_dict

    return processor


def get_logger(name: str | None = None) -> structlog.stdlib.BoundLogger:
    """Convenience wrapper to obtain a bound logger."""
    return structlog.get_logger(name)  # type: ignore[return-value]
