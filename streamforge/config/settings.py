"""Framework configuration via pydantic-settings."""

from __future__ import annotations

from enum import Enum
from typing import Optional

from pydantic import Field
from pydantic_settings import BaseSettings, SettingsConfigDict


class LogLevel(str, Enum):
    DEBUG = "DEBUG"
    INFO = "INFO"
    WARNING = "WARNING"
    ERROR = "ERROR"
    CRITICAL = "CRITICAL"


class BrokerType(str, Enum):
    REDIS = "redis"
    MEMORY = "memory"


class StreamForgeSettings(BaseSettings):
    """Central configuration for all StreamForge components.

    Values are loaded from environment variables prefixed with ``SF_``.
    Example: ``SF_SERVICE_NAME=orders`` sets ``service_name``.
    """

    model_config = SettingsConfigDict(
        env_prefix="SF_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
    )

    # --- Service identity ---
    service_name: str = Field(default="streamforge-service", description="Unique service name")
    service_version: str = Field(default="0.1.0", description="Semantic version of the service")
    service_host: str = Field(default="0.0.0.0", description="Host to bind the HTTP server")
    service_port: int = Field(default=8000, ge=1, le=65535, description="HTTP listen port")

    # --- Broker ---
    broker_type: BrokerType = Field(default=BrokerType.REDIS, description="Message broker backend")
    redis_url: str = Field(default="redis://localhost:6379/0", description="Redis connection URL")
    redis_max_connections: int = Field(default=20, ge=1, description="Redis connection-pool size")

    # --- Worker pool ---
    worker_concurrency: int = Field(default=10, ge=1, description="Max concurrent worker tasks")
    worker_poll_interval_ms: int = Field(
        default=100, ge=10, description="Broker poll interval in ms"
    )

    # --- Circuit breaker ---
    cb_failure_threshold: int = Field(
        default=5, ge=1, description="Failures before the circuit opens"
    )
    cb_recovery_timeout_s: float = Field(
        default=30.0, gt=0, description="Seconds to wait before half-open probe"
    )
    cb_half_open_max_calls: int = Field(
        default=3, ge=1, description="Max trial calls in half-open state"
    )

    # --- Retry ---
    retry_max_attempts: int = Field(default=3, ge=1, description="Default retry attempts")
    retry_base_delay_s: float = Field(default=1.0, gt=0, description="Base delay for backoff")
    retry_max_delay_s: float = Field(default=60.0, gt=0, description="Ceiling for backoff delay")

    # --- Observability ---
    log_level: LogLevel = Field(default=LogLevel.INFO, description="Root log level")
    log_json: bool = Field(default=True, description="Emit structured JSON logs")
    tracing_enabled: bool = Field(default=True, description="Enable OpenTelemetry tracing")
    tracing_endpoint: Optional[str] = Field(
        default=None, description="OTLP collector endpoint (gRPC)"
    )

    # --- Service discovery ---
    discovery_enabled: bool = Field(default=True, description="Register with service registry")
    discovery_ttl_s: int = Field(default=30, ge=5, description="Registration TTL in seconds")
    discovery_heartbeat_s: int = Field(default=10, ge=1, description="Heartbeat interval")

    # --- Graceful shutdown ---
    shutdown_timeout_s: float = Field(
        default=30.0, gt=0, description="Max seconds to wait for in-flight work on shutdown"
    )


def get_settings(**overrides: object) -> StreamForgeSettings:
    """Create a settings instance, optionally overriding fields for tests."""
    return StreamForgeSettings(**overrides)  # type: ignore[arg-type]
