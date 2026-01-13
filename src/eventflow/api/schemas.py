"""
EventFlow API Request/Response Schemas

Pydantic models for API endpoints.
"""

from datetime import datetime
from typing import Any
from uuid import UUID

from pydantic import BaseModel, Field


# ============================================================================
# Health & Status
# ============================================================================

class HealthResponse(BaseModel):
    """Health check response."""
    status: str = Field(description="Overall health status")
    version: str = Field(description="Application version")
    uptime_seconds: float = Field(description="Time since startup")
    timestamp: datetime = Field(default_factory=datetime.utcnow)
    checks: dict[str, bool] = Field(default_factory=dict, description="Component health checks")


class ReadinessResponse(BaseModel):
    """Readiness check response."""
    ready: bool
    database: bool
    broker: bool
    details: dict[str, Any] = Field(default_factory=dict)


# ============================================================================
# Event API
# ============================================================================

class PublishEventRequest(BaseModel):
    """Request to publish a single event."""
    type: str = Field(description="Event type (e.g., user.created)")
    data: dict[str, Any] = Field(description="Event payload")
    priority: str = Field(default="normal", description="Event priority")
    correlation_id: UUID | None = Field(default=None, description="Correlation ID for tracing")
    partition_key: str | None = Field(default=None, description="Partition key for ordering")
    
    model_config = {
        "json_schema_extra": {
            "example": {
                "type": "user.created",
                "data": {
                    "user_id": "usr_123",
                    "email": "user@example.com",
                    "username": "johndoe"
                },
                "priority": "normal",
                "partition_key": "usr_123"
            }
        }
    }


class PublishBatchRequest(BaseModel):
    """Request to publish multiple events."""
    events: list[PublishEventRequest] = Field(min_length=1, max_length=1000)


class PublishEventResponse(BaseModel):
    """Response after publishing an event."""
    success: bool
    event_id: UUID
    message_id: str
    topic: str
    timestamp: datetime = Field(default_factory=datetime.utcnow)


class PublishBatchResponse(BaseModel):
    """Response after publishing a batch of events."""
    success: bool
    total: int
    published: int
    failed: int
    events: list[PublishEventResponse]
    errors: list[dict[str, Any]] = Field(default_factory=list)


# ============================================================================
# Event Query API
# ============================================================================

class EventQueryParams(BaseModel):
    """Query parameters for listing events."""
    event_type: str | None = None
    source: str | None = None
    status: str | None = None
    start_time: datetime | None = None
    end_time: datetime | None = None
    partition_key: str | None = None
    correlation_id: UUID | None = None
    limit: int = Field(default=100, ge=1, le=1000)
    offset: int = Field(default=0, ge=0)


class EventResponse(BaseModel):
    """Single event in query response."""
    id: UUID
    event_id: UUID
    source: str
    type: str
    data: dict[str, Any]
    priority: str
    status: str
    correlation_id: UUID | None
    partition_key: str | None
    retry_count: int
    event_time: datetime
    processed_at: datetime | None


class EventListResponse(BaseModel):
    """Paginated list of events."""
    total: int
    limit: int
    offset: int
    events: list[EventResponse]


# ============================================================================
# Dead Letter Queue API
# ============================================================================

class DLQEventResponse(BaseModel):
    """Dead letter queue event response."""
    id: UUID
    original_event_id: UUID
    event_type: str
    source: str
    data: dict[str, Any]
    failure_reason: str
    failure_count: int
    last_attempt_at: datetime
    is_resolved: bool
    created_at: datetime


class DLQListResponse(BaseModel):
    """List of DLQ events."""
    total: int
    events: list[DLQEventResponse]


class DLQReprocessRequest(BaseModel):
    """Request to reprocess DLQ events."""
    event_ids: list[UUID] = Field(min_length=1, max_length=100)


class DLQResolveRequest(BaseModel):
    """Request to mark DLQ events as resolved."""
    event_ids: list[UUID] = Field(min_length=1, max_length=100)
    resolution_notes: str | None = None
    resolved_by: str


# ============================================================================
# Subscription API
# ============================================================================

class CreateSubscriptionRequest(BaseModel):
    """Request to create an event subscription."""
    name: str = Field(min_length=1, max_length=255)
    consumer_group: str
    event_types: list[str] = Field(default_factory=list, description="Empty = all types")
    sources: list[str] = Field(default_factory=list, description="Empty = all sources")
    webhook_url: str | None = None
    filter_expression: str | None = None


class SubscriptionResponse(BaseModel):
    """Subscription details response."""
    id: UUID
    name: str
    consumer_group: str
    event_types: list[str]
    sources: list[str]
    webhook_url: str | None
    is_active: bool
    created_at: datetime
    updated_at: datetime


class SubscriptionListResponse(BaseModel):
    """List of subscriptions."""
    total: int
    subscriptions: list[SubscriptionResponse]


# ============================================================================
# Metrics API
# ============================================================================

class MetricsSummary(BaseModel):
    """Summary of event metrics."""
    total_events: int
    events_per_minute: float
    success_rate: float
    avg_processing_time_ms: float
    active_consumers: int
    pending_events: int
    dlq_count: int


class TopicMetrics(BaseModel):
    """Metrics for a specific topic."""
    topic: str
    total_events: int
    pending: int
    processed: int
    failed: int
    avg_latency_ms: float


class MetricsResponse(BaseModel):
    """Full metrics response."""
    summary: MetricsSummary
    topics: list[TopicMetrics]
    timestamp: datetime = Field(default_factory=datetime.utcnow)


# ============================================================================
# Error Responses
# ============================================================================

class ErrorDetail(BaseModel):
    """Detailed error information."""
    code: str
    message: str
    field: str | None = None
    details: dict[str, Any] | None = None


class ErrorResponse(BaseModel):
    """Standard error response."""
    error: str
    message: str
    details: list[ErrorDetail] = Field(default_factory=list)
    request_id: str | None = None
    timestamp: datetime = Field(default_factory=datetime.utcnow)
