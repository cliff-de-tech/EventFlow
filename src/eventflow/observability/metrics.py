"""
EventFlow Metrics Collection

Prometheus-compatible metrics for monitoring and alerting.
"""

from prometheus_client import (
    Counter,
    Gauge,
    Histogram,
    Info,
    generate_latest,
    CONTENT_TYPE_LATEST,
)

from eventflow.config import settings


# ============================================================================
# Application Info
# ============================================================================

APP_INFO = Info(
    "eventflow",
    "EventFlow application information",
)
APP_INFO.info({
    "version": settings.app_version,
    "environment": settings.environment,
})


# ============================================================================
# Event Metrics
# ============================================================================

EVENTS_PUBLISHED = Counter(
    "eventflow_events_published_total",
    "Total number of events published",
    ["topic", "event_type", "priority"],
)

EVENTS_PROCESSED = Counter(
    "eventflow_events_processed_total",
    "Total number of events processed",
    ["topic", "event_type", "status"],
)

EVENTS_FAILED = Counter(
    "eventflow_events_failed_total",
    "Total number of events that failed processing",
    ["topic", "event_type", "error_type"],
)

EVENTS_RETRIED = Counter(
    "eventflow_events_retried_total",
    "Total number of event retries",
    ["topic", "event_type"],
)

EVENTS_DLQ = Counter(
    "eventflow_events_dlq_total",
    "Total number of events sent to DLQ",
    ["topic", "event_type"],
)


# ============================================================================
# Processing Metrics
# ============================================================================

PROCESSING_TIME = Histogram(
    "eventflow_event_processing_seconds",
    "Time spent processing events",
    ["topic", "event_type"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0),
)

PUBLISH_TIME = Histogram(
    "eventflow_event_publish_seconds",
    "Time spent publishing events",
    ["topic"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
)

BATCH_SIZE = Histogram(
    "eventflow_batch_size",
    "Size of event batches",
    ["topic"],
    buckets=(1, 5, 10, 25, 50, 100, 250, 500, 1000),
)


# ============================================================================
# Queue Metrics
# ============================================================================

PENDING_EVENTS = Gauge(
    "eventflow_pending_events",
    "Number of events pending processing",
    ["topic"],
)

DLQ_SIZE = Gauge(
    "eventflow_dlq_size",
    "Number of events in dead letter queue",
    ["event_type"],
)


# ============================================================================
# Consumer Metrics
# ============================================================================

ACTIVE_CONSUMERS = Gauge(
    "eventflow_active_consumers",
    "Number of active event consumers",
    ["consumer_group"],
)

CONSUMER_LAG = Gauge(
    "eventflow_consumer_lag",
    "Consumer lag (pending messages)",
    ["consumer_group", "topic"],
)


# ============================================================================
# API Metrics
# ============================================================================

HTTP_REQUESTS = Counter(
    "eventflow_http_requests_total",
    "Total HTTP requests",
    ["method", "endpoint", "status_code"],
)

HTTP_REQUEST_DURATION = Histogram(
    "eventflow_http_request_duration_seconds",
    "HTTP request duration",
    ["method", "endpoint"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0),
)

ACTIVE_CONNECTIONS = Gauge(
    "eventflow_active_connections",
    "Number of active HTTP connections",
)


# ============================================================================
# Database Metrics
# ============================================================================

DB_CONNECTIONS = Gauge(
    "eventflow_db_connections",
    "Number of database connections",
    ["state"],  # active, idle
)

DB_QUERY_DURATION = Histogram(
    "eventflow_db_query_duration_seconds",
    "Database query duration",
    ["query_type"],
    buckets=(0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0),
)


# ============================================================================
# Helper Functions
# ============================================================================

def record_event_published(topic: str, event_type: str, priority: str) -> None:
    """Record an event published metric."""
    EVENTS_PUBLISHED.labels(topic=topic, event_type=event_type, priority=priority).inc()


def record_event_processed(topic: str, event_type: str, success: bool) -> None:
    """Record an event processed metric."""
    status = "success" if success else "failure"
    EVENTS_PROCESSED.labels(topic=topic, event_type=event_type, status=status).inc()


def record_event_failed(topic: str, event_type: str, error_type: str) -> None:
    """Record an event failure metric."""
    EVENTS_FAILED.labels(topic=topic, event_type=event_type, error_type=error_type).inc()


def record_processing_time(topic: str, event_type: str, duration: float) -> None:
    """Record event processing time."""
    PROCESSING_TIME.labels(topic=topic, event_type=event_type).observe(duration)


def record_http_request(method: str, endpoint: str, status_code: int, duration: float) -> None:
    """Record HTTP request metrics."""
    HTTP_REQUESTS.labels(method=method, endpoint=endpoint, status_code=str(status_code)).inc()
    HTTP_REQUEST_DURATION.labels(method=method, endpoint=endpoint).observe(duration)


def get_metrics() -> bytes:
    """Get all metrics in Prometheus format."""
    return generate_latest()


def get_metrics_content_type() -> str:
    """Get content type for Prometheus metrics."""
    return CONTENT_TYPE_LATEST
