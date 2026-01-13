"""
EventFlow Observability Package

Logging, metrics, and reliability utilities.
"""

from eventflow.observability.logging import (
    RequestLogger,
    get_logger,
    setup_logging,
)
from eventflow.observability.metrics import (
    get_metrics,
    get_metrics_content_type,
    record_event_failed,
    record_event_processed,
    record_event_published,
    record_http_request,
    record_processing_time,
)
from eventflow.observability.retry import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    RetryConfig,
    calculate_backoff_delay,
    get_circuit_breaker,
    retry_async,
    with_retry,
)

__all__ = [
    # Logging
    "setup_logging",
    "get_logger",
    "RequestLogger",
    # Metrics
    "get_metrics",
    "get_metrics_content_type",
    "record_event_published",
    "record_event_processed",
    "record_event_failed",
    "record_processing_time",
    "record_http_request",
    # Retry
    "RetryConfig",
    "retry_async",
    "with_retry",
    "calculate_backoff_delay",
    "CircuitBreaker",
    "CircuitBreakerOpenError",
    "get_circuit_breaker",
]
