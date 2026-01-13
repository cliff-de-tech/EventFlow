"""
EventFlow Database Models

SQLAlchemy models for persistent event storage and tracking.
"""

from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

from sqlalchemy import (
    JSON,
    Boolean,
    DateTime,
    Enum,
    Float,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
)
from sqlalchemy.dialects.postgresql import UUID as PGUUID
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class Base(DeclarativeBase):
    """Base class for all database models."""
    pass


class StoredEvent(Base):
    """
    Persistent storage for all events.
    
    Stores events with full metadata for audit trails, replay,
    and analytics queries.
    """
    __tablename__ = "events"
    
    # Primary key
    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
    )
    
    # CloudEvents fields
    event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        unique=True,
        index=True,
    )
    source: Mapped[str] = mapped_column(String(255), index=True)
    event_type: Mapped[str] = mapped_column(String(255), index=True)
    subject: Mapped[str | None] = mapped_column(String(255), nullable=True)
    
    # Event data
    data: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    data_schema: Mapped[str | None] = mapped_column(String(500), nullable=True)
    
    # Processing metadata
    priority: Mapped[str] = mapped_column(String(20), default="normal")
    status: Mapped[str] = mapped_column(String(20), default="pending", index=True)
    correlation_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        nullable=True,
        index=True,
    )
    causation_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        nullable=True,
    )
    partition_key: Mapped[str | None] = mapped_column(String(255), nullable=True, index=True)
    
    # Retry tracking
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    max_retries: Mapped[int] = mapped_column(Integer, default=3)
    last_error: Mapped[str | None] = mapped_column(Text, nullable=True)
    
    # Timestamps
    event_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
        index=True,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
    )
    processed_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    
    # Indexes for common query patterns
    __table_args__ = (
        Index("ix_events_type_time", "event_type", "event_time"),
        Index("ix_events_source_time", "source", "event_time"),
        Index("ix_events_status_time", "status", "event_time"),
        Index("ix_events_partition_time", "partition_key", "event_time"),
    )


class DeadLetterEvent(Base):
    """
    Dead letter queue storage for failed events.
    
    Stores events that have exhausted all retry attempts
    for manual inspection and potential reprocessing.
    """
    __tablename__ = "dead_letter_events"
    
    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
    )
    
    # Reference to original event
    original_event_id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        index=True,
    )
    
    # Event data (full copy for independence)
    source: Mapped[str] = mapped_column(String(255))
    event_type: Mapped[str] = mapped_column(String(255), index=True)
    data: Mapped[dict[str, Any]] = mapped_column(JSON)
    
    # Failure information
    failure_reason: Mapped[str] = mapped_column(Text)
    failure_count: Mapped[int] = mapped_column(Integer)
    last_attempt_at: Mapped[datetime] = mapped_column(DateTime(timezone=True))
    
    # Processing history
    processing_history: Mapped[list[dict[str, Any]]] = mapped_column(JSON, default=list)
    
    # Status
    is_resolved: Mapped[bool] = mapped_column(Boolean, default=False, index=True)
    resolved_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    resolved_by: Mapped[str | None] = mapped_column(String(255), nullable=True)
    resolution_notes: Mapped[str | None] = mapped_column(Text, nullable=True)
    
    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
        index=True,
    )
    
    __table_args__ = (
        Index("ix_dlq_type_created", "event_type", "created_at"),
        Index("ix_dlq_unresolved", "is_resolved", "created_at"),
    )


class EventConsumerOffset(Base):
    """
    Tracks consumer group offsets for exactly-once processing.
    
    Ensures consumers can resume from where they left off
    after restarts or failures.
    """
    __tablename__ = "consumer_offsets"
    
    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
    )
    
    # Consumer identification
    consumer_group: Mapped[str] = mapped_column(String(255))
    topic: Mapped[str] = mapped_column(String(255))
    partition: Mapped[int] = mapped_column(Integer, default=0)
    
    # Offset tracking
    last_event_id: Mapped[UUID | None] = mapped_column(
        PGUUID(as_uuid=True),
        nullable=True,
    )
    last_event_time: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    events_processed: Mapped[int] = mapped_column(Integer, default=0)
    
    # Timestamps
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )
    
    __table_args__ = (
        UniqueConstraint("consumer_group", "topic", "partition", name="uq_consumer_offset"),
        Index("ix_consumer_group", "consumer_group"),
    )


class EventMetrics(Base):
    """
    Aggregated event metrics for monitoring and analytics.
    
    Pre-computed metrics for fast dashboard queries.
    """
    __tablename__ = "event_metrics"
    
    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
    )
    
    # Time bucket
    bucket_time: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        index=True,
    )
    bucket_size_minutes: Mapped[int] = mapped_column(Integer, default=5)
    
    # Dimensions
    event_type: Mapped[str] = mapped_column(String(255), index=True)
    source: Mapped[str | None] = mapped_column(String(255), nullable=True)
    
    # Counts
    total_count: Mapped[int] = mapped_column(Integer, default=0)
    success_count: Mapped[int] = mapped_column(Integer, default=0)
    failure_count: Mapped[int] = mapped_column(Integer, default=0)
    retry_count: Mapped[int] = mapped_column(Integer, default=0)
    
    # Latency metrics (milliseconds)
    avg_processing_time_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    p50_processing_time_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    p95_processing_time_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    p99_processing_time_ms: Mapped[float | None] = mapped_column(Float, nullable=True)
    
    __table_args__ = (
        UniqueConstraint("bucket_time", "event_type", "source", name="uq_metrics_bucket"),
        Index("ix_metrics_type_time", "event_type", "bucket_time"),
    )


class Subscription(Base):
    """
    Event subscriptions for consumers.
    
    Defines which events a consumer group is interested in
    and any filtering rules.
    """
    __tablename__ = "subscriptions"
    
    id: Mapped[UUID] = mapped_column(
        PGUUID(as_uuid=True),
        primary_key=True,
        default=uuid4,
    )
    
    # Subscription identification
    name: Mapped[str] = mapped_column(String(255), unique=True)
    consumer_group: Mapped[str] = mapped_column(String(255), index=True)
    
    # Event filtering
    event_types: Mapped[list[str]] = mapped_column(JSON, default=list)  # Empty = all types
    sources: Mapped[list[str]] = mapped_column(JSON, default=list)  # Empty = all sources
    filter_expression: Mapped[str | None] = mapped_column(Text, nullable=True)
    
    # Delivery configuration
    webhook_url: Mapped[str | None] = mapped_column(String(500), nullable=True)
    retry_policy: Mapped[dict[str, Any]] = mapped_column(JSON, default=dict)
    
    # Status
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, index=True)
    
    # Timestamps
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        default=datetime.utcnow,
        onupdate=datetime.utcnow,
    )
