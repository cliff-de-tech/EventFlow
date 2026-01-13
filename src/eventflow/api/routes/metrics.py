"""
EventFlow Metrics API Router

Endpoints for accessing system metrics and statistics.
"""

from datetime import datetime, timedelta
from typing import Any

from fastapi import APIRouter, Query
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.api.dependencies import DatabaseSession, MessageBroker
from eventflow.api.schemas import MetricsResponse, MetricsSummary, TopicMetrics
from eventflow.models import DeadLetterEvent, EventMetrics, StoredEvent

logger = structlog.get_logger()

router = APIRouter(prefix="/metrics", tags=["Metrics"])


@router.get(
    "",
    response_model=MetricsResponse,
    summary="Get system metrics",
    description="Get comprehensive system metrics and statistics.",
)
async def get_metrics(
    db: DatabaseSession,
    broker: MessageBroker,
) -> MetricsResponse:
    """
    Get comprehensive system metrics.
    
    Includes:
    - Overall event statistics
    - Per-topic metrics
    - Processing latency
    - DLQ status
    """
    # Get total events
    total_events = await db.scalar(select(func.count(StoredEvent.id))) or 0
    
    # Get events in the last minute for rate calculation
    one_minute_ago = datetime.utcnow() - timedelta(minutes=1)
    recent_events = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.event_time >= one_minute_ago)
    ) or 0
    
    # Get success/failure counts
    success_count = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.status == "completed")
    ) or 0
    
    failure_count = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.status == "failed")
    ) or 0
    
    # Calculate success rate
    processed_total = success_count + failure_count
    success_rate = (success_count / processed_total * 100) if processed_total > 0 else 100.0
    
    # Get pending events
    pending_events = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.status == "pending")
    ) or 0
    
    # Get DLQ count
    dlq_count = await db.scalar(
        select(func.count(DeadLetterEvent.id)).where(DeadLetterEvent.is_resolved == False)
    ) or 0
    
    # Get per-topic metrics
    topic_query = (
        select(
            StoredEvent.event_type,
            func.count(StoredEvent.id).label("total"),
            func.count(StoredEvent.id).filter(StoredEvent.status == "pending").label("pending"),
            func.count(StoredEvent.id).filter(StoredEvent.status == "completed").label("processed"),
            func.count(StoredEvent.id).filter(StoredEvent.status == "failed").label("failed"),
        )
        .group_by(StoredEvent.event_type)
        .order_by(func.count(StoredEvent.id).desc())
        .limit(10)
    )
    
    result = await db.execute(topic_query)
    topics = [
        TopicMetrics(
            topic=row.event_type,
            total_events=row.total,
            pending=row.pending,
            processed=row.processed,
            failed=row.failed,
            avg_latency_ms=0.0,  # Would need proper tracking
        )
        for row in result.all()
    ]
    
    # Get active consumers from broker (approximate)
    active_consumers = 0
    try:
        # This is a simplified check - in production you'd track this properly
        info = await broker.client.info("clients")
        active_consumers = info.get("connected_clients", 0)
    except Exception:
        pass
    
    summary = MetricsSummary(
        total_events=total_events,
        events_per_minute=float(recent_events),
        success_rate=success_rate,
        avg_processing_time_ms=0.0,  # Would need proper tracking
        active_consumers=active_consumers,
        pending_events=pending_events,
        dlq_count=dlq_count,
    )
    
    return MetricsResponse(
        summary=summary,
        topics=topics,
    )


@router.get(
    "/events/hourly",
    summary="Hourly event counts",
    description="Get event counts grouped by hour.",
)
async def get_hourly_events(
    db: DatabaseSession,
    hours: int = Query(default=24, ge=1, le=168),
) -> dict[str, Any]:
    """Get event counts grouped by hour for the specified period."""
    start_time = datetime.utcnow() - timedelta(hours=hours)
    
    # This query works for PostgreSQL
    query = (
        select(
            func.date_trunc("hour", StoredEvent.event_time).label("hour"),
            func.count(StoredEvent.id).label("count"),
        )
        .where(StoredEvent.event_time >= start_time)
        .group_by(func.date_trunc("hour", StoredEvent.event_time))
        .order_by(func.date_trunc("hour", StoredEvent.event_time))
    )
    
    result = await db.execute(query)
    rows = result.all()
    
    return {
        "period_hours": hours,
        "data": [
            {"hour": row.hour.isoformat() if row.hour else None, "count": row.count}
            for row in rows
        ],
    }


@router.get(
    "/events/by-type",
    summary="Events by type",
    description="Get event counts grouped by event type.",
)
async def get_events_by_type(
    db: DatabaseSession,
    limit: int = Query(default=20, ge=1, le=100),
) -> dict[str, Any]:
    """Get event counts grouped by type."""
    query = (
        select(
            StoredEvent.event_type,
            func.count(StoredEvent.id).label("count"),
        )
        .group_by(StoredEvent.event_type)
        .order_by(func.count(StoredEvent.id).desc())
        .limit(limit)
    )
    
    result = await db.execute(query)
    rows = result.all()
    
    return {
        "types": [
            {"type": row.event_type, "count": row.count}
            for row in rows
        ],
    }


@router.get(
    "/events/by-status",
    summary="Events by status",
    description="Get event counts grouped by processing status.",
)
async def get_events_by_status(
    db: DatabaseSession,
) -> dict[str, Any]:
    """Get event counts grouped by status."""
    query = (
        select(
            StoredEvent.status,
            func.count(StoredEvent.id).label("count"),
        )
        .group_by(StoredEvent.status)
    )
    
    result = await db.execute(query)
    rows = result.all()
    
    return {
        "statuses": [
            {"status": row.status, "count": row.count}
            for row in rows
        ],
    }


@router.get(
    "/prometheus",
    summary="Prometheus metrics",
    description="Get metrics in Prometheus format.",
)
async def prometheus_metrics(
    db: DatabaseSession,
) -> str:
    """
    Export metrics in Prometheus format.
    
    Useful for Prometheus scraping.
    """
    # Get basic counts
    total_events = await db.scalar(select(func.count(StoredEvent.id))) or 0
    pending_events = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.status == "pending")
    ) or 0
    completed_events = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.status == "completed")
    ) or 0
    failed_events = await db.scalar(
        select(func.count(StoredEvent.id)).where(StoredEvent.status == "failed")
    ) or 0
    dlq_events = await db.scalar(
        select(func.count(DeadLetterEvent.id)).where(DeadLetterEvent.is_resolved == False)
    ) or 0
    
    # Build Prometheus format output
    lines = [
        "# HELP eventflow_events_total Total number of events",
        "# TYPE eventflow_events_total counter",
        f"eventflow_events_total {total_events}",
        "",
        "# HELP eventflow_events_pending Number of pending events",
        "# TYPE eventflow_events_pending gauge",
        f"eventflow_events_pending {pending_events}",
        "",
        "# HELP eventflow_events_completed Number of completed events",
        "# TYPE eventflow_events_completed counter",
        f"eventflow_events_completed {completed_events}",
        "",
        "# HELP eventflow_events_failed Number of failed events",
        "# TYPE eventflow_events_failed counter",
        f"eventflow_events_failed {failed_events}",
        "",
        "# HELP eventflow_dlq_events Number of events in DLQ",
        "# TYPE eventflow_dlq_events gauge",
        f"eventflow_dlq_events {dlq_events}",
    ]
    
    return "\n".join(lines)
