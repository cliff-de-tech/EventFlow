"""
EventFlow Dead Letter Queue API Router

Endpoints for managing failed events in the DLQ.
"""

from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.api.dependencies import DatabaseSession, Pagination, Producer
from eventflow.api.schemas import (
    DLQEventResponse,
    DLQListResponse,
    DLQReprocessRequest,
    DLQResolveRequest,
)
from eventflow.models import DeadLetterEvent, StoredEvent
from eventflow.schemas import EventMetadata, EventPriority, RawEvent

logger = structlog.get_logger()

router = APIRouter(prefix="/dlq", tags=["Dead Letter Queue"])


@router.get(
    "",
    response_model=DLQListResponse,
    summary="List DLQ events",
    description="List events in the dead letter queue.",
)
async def list_dlq_events(
    db: DatabaseSession,
    pagination: Pagination,
    event_type: str | None = Query(default=None),
    is_resolved: bool | None = Query(default=None),
) -> DLQListResponse:
    """
    List events in the dead letter queue.
    
    These are events that failed processing after all retry attempts.
    """
    query = select(DeadLetterEvent)
    count_query = select(func.count(DeadLetterEvent.id))
    
    if event_type:
        query = query.where(DeadLetterEvent.event_type == event_type)
        count_query = count_query.where(DeadLetterEvent.event_type == event_type)
    
    if is_resolved is not None:
        query = query.where(DeadLetterEvent.is_resolved == is_resolved)
        count_query = count_query.where(DeadLetterEvent.is_resolved == is_resolved)
    
    total = await db.scalar(count_query) or 0
    
    query = query.order_by(DeadLetterEvent.created_at.desc())
    query = query.offset(pagination.offset).limit(pagination.limit)
    
    result = await db.execute(query)
    events = result.scalars().all()
    
    return DLQListResponse(
        total=total,
        events=[
            DLQEventResponse(
                id=e.id,
                original_event_id=e.original_event_id,
                event_type=e.event_type,
                source=e.source,
                data=e.data,
                failure_reason=e.failure_reason,
                failure_count=e.failure_count,
                last_attempt_at=e.last_attempt_at,
                is_resolved=e.is_resolved,
                created_at=e.created_at,
            )
            for e in events
        ],
    )


@router.get(
    "/{dlq_id}",
    response_model=DLQEventResponse,
    summary="Get DLQ event",
    description="Get details of a specific DLQ event.",
)
async def get_dlq_event(
    dlq_id: UUID,
    db: DatabaseSession,
) -> DLQEventResponse:
    """Get a specific DLQ event by ID."""
    query = select(DeadLetterEvent).where(DeadLetterEvent.id == dlq_id)
    result = await db.execute(query)
    event = result.scalar_one_or_none()
    
    if not event:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"DLQ event {dlq_id} not found",
        )
    
    return DLQEventResponse(
        id=event.id,
        original_event_id=event.original_event_id,
        event_type=event.event_type,
        source=event.source,
        data=event.data,
        failure_reason=event.failure_reason,
        failure_count=event.failure_count,
        last_attempt_at=event.last_attempt_at,
        is_resolved=event.is_resolved,
        created_at=event.created_at,
    )


@router.post(
    "/reprocess",
    summary="Reprocess DLQ events",
    description="Attempt to reprocess failed events.",
)
async def reprocess_dlq_events(
    request: DLQReprocessRequest,
    db: DatabaseSession,
    producer: Producer,
) -> dict[str, Any]:
    """
    Reprocess events from the DLQ.
    
    Events will be republished to their original topics for another
    processing attempt.
    """
    reprocessed = 0
    failed = 0
    errors: list[dict[str, Any]] = []
    
    for event_id in request.event_ids:
        try:
            # Get DLQ event
            query = select(DeadLetterEvent).where(
                DeadLetterEvent.id == event_id,
                DeadLetterEvent.is_resolved == False,
            )
            result = await db.execute(query)
            dlq_event = result.scalar_one_or_none()
            
            if not dlq_event:
                errors.append({"event_id": str(event_id), "error": "Not found or already resolved"})
                failed += 1
                continue
            
            # Recreate event
            metadata = EventMetadata(
                id=dlq_event.original_event_id,
                source=dlq_event.source,
                type=dlq_event.event_type,
                priority=EventPriority.HIGH,  # Bump priority for retries
            )
            
            event = RawEvent(metadata=metadata, data=dlq_event.data)
            topic = f"events:{dlq_event.event_type.split('.')[0]}"
            
            # Republish
            await producer.publish(topic, event)
            
            # Update DLQ record
            dlq_event.processing_history.append({
                "action": "reprocessed",
                "timestamp": datetime.utcnow().isoformat(),
            })
            
            reprocessed += 1
            
            logger.info(
                "Reprocessed DLQ event",
                dlq_id=str(event_id),
                original_event_id=str(dlq_event.original_event_id),
            )
            
        except Exception as e:
            errors.append({"event_id": str(event_id), "error": str(e)})
            failed += 1
            logger.error("Failed to reprocess DLQ event", event_id=str(event_id), error=str(e))
    
    await db.commit()
    
    return {
        "reprocessed": reprocessed,
        "failed": failed,
        "errors": errors,
    }


@router.post(
    "/resolve",
    summary="Resolve DLQ events",
    description="Mark DLQ events as resolved (manually handled).",
)
async def resolve_dlq_events(
    request: DLQResolveRequest,
    db: DatabaseSession,
) -> dict[str, Any]:
    """
    Mark DLQ events as resolved.
    
    Use this when events have been manually handled or are no longer relevant.
    """
    stmt = (
        update(DeadLetterEvent)
        .where(DeadLetterEvent.id.in_(request.event_ids))
        .values(
            is_resolved=True,
            resolved_at=datetime.utcnow(),
            resolved_by=request.resolved_by,
            resolution_notes=request.resolution_notes,
        )
    )
    
    result = await db.execute(stmt)
    await db.commit()
    
    logger.info(
        "Resolved DLQ events",
        count=result.rowcount,
        resolved_by=request.resolved_by,
    )
    
    return {
        "resolved": result.rowcount,
        "resolved_by": request.resolved_by,
    }


@router.get(
    "/stats",
    summary="DLQ statistics",
    description="Get statistics about the dead letter queue.",
)
async def dlq_stats(
    db: DatabaseSession,
) -> dict[str, Any]:
    """Get DLQ statistics."""
    # Total counts
    total_query = select(func.count(DeadLetterEvent.id))
    total = await db.scalar(total_query) or 0
    
    # Unresolved count
    unresolved_query = select(func.count(DeadLetterEvent.id)).where(
        DeadLetterEvent.is_resolved == False
    )
    unresolved = await db.scalar(unresolved_query) or 0
    
    # By event type
    type_query = (
        select(
            DeadLetterEvent.event_type,
            func.count(DeadLetterEvent.id).label("count"),
        )
        .where(DeadLetterEvent.is_resolved == False)
        .group_by(DeadLetterEvent.event_type)
        .order_by(func.count(DeadLetterEvent.id).desc())
        .limit(10)
    )
    
    result = await db.execute(type_query)
    by_type = [{"type": row.event_type, "count": row.count} for row in result.all()]
    
    return {
        "total": total,
        "unresolved": unresolved,
        "resolved": total - unresolved,
        "by_type": by_type,
    }
