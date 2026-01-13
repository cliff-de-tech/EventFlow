"""
EventFlow Events API Router

REST API endpoints for event publishing and querying.
"""

from datetime import datetime
from typing import Any
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.api.dependencies import (
    DatabaseSession,
    Pagination,
    Producer,
    RateLimit,
    RequestId,
)
from eventflow.api.schemas import (
    ErrorResponse,
    EventListResponse,
    EventQueryParams,
    EventResponse,
    PublishBatchRequest,
    PublishBatchResponse,
    PublishEventRequest,
    PublishEventResponse,
)
from eventflow.models import StoredEvent
from eventflow.schemas import EventMetadata, EventPriority, RawEvent

logger = structlog.get_logger()

router = APIRouter(prefix="/events", tags=["Events"])


# ============================================================================
# Event Publishing
# ============================================================================

@router.post(
    "/publish",
    response_model=PublishEventResponse,
    status_code=status.HTTP_201_CREATED,
    responses={
        400: {"model": ErrorResponse},
        429: {"model": ErrorResponse},
        500: {"model": ErrorResponse},
    },
    summary="Publish a single event",
    description="Publish an event to the event stream for processing.",
)
async def publish_event(
    request: PublishEventRequest,
    producer: Producer,
    db: DatabaseSession,
    request_id: RequestId,
    _rate_limit: RateLimit,
) -> PublishEventResponse:
    """
    Publish a single event to the event stream.
    
    The event will be:
    1. Validated against the schema
    2. Published to the message broker
    3. Persisted to the database for querying
    """
    try:
        # Create event metadata
        priority = EventPriority(request.priority) if request.priority else EventPriority.NORMAL
        
        metadata = EventMetadata(
            source="eventflow-api",
            type=request.type,
            priority=priority,
            correlation_id=request.correlation_id,
            partition_key=request.partition_key,
        )
        
        # Create raw event
        event = RawEvent(metadata=metadata, data=request.data)
        
        # Determine topic based on event type
        topic = _get_topic_for_event(request.type)
        
        # Publish to broker
        message_id = await producer.publish(topic, event)
        
        # Persist to database
        stored_event = StoredEvent(
            event_id=metadata.id,
            source=metadata.source,
            event_type=metadata.type,
            data=request.data,
            priority=priority.value,
            status="pending",
            correlation_id=request.correlation_id,
            partition_key=request.partition_key,
            event_time=metadata.time,
        )
        db.add(stored_event)
        await db.commit()
        
        logger.info(
            "Event published",
            event_id=str(metadata.id),
            event_type=request.type,
            topic=topic,
            message_id=message_id,
            request_id=request_id,
        )
        
        return PublishEventResponse(
            success=True,
            event_id=metadata.id,
            message_id=message_id,
            topic=topic,
        )
        
    except ValueError as e:
        logger.warning("Invalid event request", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=str(e),
        )
    except Exception as e:
        logger.error("Failed to publish event", error=str(e))
        raise HTTPException(
            status_code=status.HTTP_500_INTERNAL_SERVER_ERROR,
            detail="Failed to publish event",
        )


@router.post(
    "/publish/batch",
    response_model=PublishBatchResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Publish multiple events",
    description="Publish a batch of events for efficient bulk processing.",
)
async def publish_batch(
    request: PublishBatchRequest,
    producer: Producer,
    db: DatabaseSession,
    request_id: RequestId,
    _rate_limit: RateLimit,
) -> PublishBatchResponse:
    """
    Publish multiple events in a single request.
    
    More efficient than individual publishes for high-volume scenarios.
    """
    published: list[PublishEventResponse] = []
    errors: list[dict[str, Any]] = []
    
    for i, event_request in enumerate(request.events):
        try:
            priority = EventPriority(event_request.priority) if event_request.priority else EventPriority.NORMAL
            
            metadata = EventMetadata(
                source="eventflow-api",
                type=event_request.type,
                priority=priority,
                correlation_id=event_request.correlation_id,
                partition_key=event_request.partition_key,
            )
            
            event = RawEvent(metadata=metadata, data=event_request.data)
            topic = _get_topic_for_event(event_request.type)
            
            message_id = await producer.publish(topic, event)
            
            # Persist to database
            stored_event = StoredEvent(
                event_id=metadata.id,
                source=metadata.source,
                event_type=metadata.type,
                data=event_request.data,
                priority=priority.value,
                status="pending",
                correlation_id=event_request.correlation_id,
                partition_key=event_request.partition_key,
                event_time=metadata.time,
            )
            db.add(stored_event)
            
            published.append(PublishEventResponse(
                success=True,
                event_id=metadata.id,
                message_id=message_id,
                topic=topic,
            ))
            
        except Exception as e:
            errors.append({
                "index": i,
                "type": event_request.type,
                "error": str(e),
            })
    
    await db.commit()
    
    logger.info(
        "Batch published",
        total=len(request.events),
        published=len(published),
        failed=len(errors),
        request_id=request_id,
    )
    
    return PublishBatchResponse(
        success=len(errors) == 0,
        total=len(request.events),
        published=len(published),
        failed=len(errors),
        events=published,
        errors=errors,
    )


# ============================================================================
# Event Querying
# ============================================================================

@router.get(
    "",
    response_model=EventListResponse,
    summary="List events",
    description="Query stored events with filtering and pagination.",
)
async def list_events(
    db: DatabaseSession,
    pagination: Pagination,
    event_type: str | None = Query(default=None, description="Filter by event type"),
    source: str | None = Query(default=None, description="Filter by source"),
    status: str | None = Query(default=None, description="Filter by status"),
    start_time: datetime | None = Query(default=None, description="Filter events after this time"),
    end_time: datetime | None = Query(default=None, description="Filter events before this time"),
    partition_key: str | None = Query(default=None, description="Filter by partition key"),
    correlation_id: UUID | None = Query(default=None, description="Filter by correlation ID"),
) -> EventListResponse:
    """
    Query stored events with various filters.
    
    Results are paginated and ordered by event time (newest first).
    """
    # Build query
    query = select(StoredEvent)
    count_query = select(func.count(StoredEvent.id))
    
    # Apply filters
    if event_type:
        query = query.where(StoredEvent.event_type == event_type)
        count_query = count_query.where(StoredEvent.event_type == event_type)
    if source:
        query = query.where(StoredEvent.source == source)
        count_query = count_query.where(StoredEvent.source == source)
    if status:
        query = query.where(StoredEvent.status == status)
        count_query = count_query.where(StoredEvent.status == status)
    if start_time:
        query = query.where(StoredEvent.event_time >= start_time)
        count_query = count_query.where(StoredEvent.event_time >= start_time)
    if end_time:
        query = query.where(StoredEvent.event_time <= end_time)
        count_query = count_query.where(StoredEvent.event_time <= end_time)
    if partition_key:
        query = query.where(StoredEvent.partition_key == partition_key)
        count_query = count_query.where(StoredEvent.partition_key == partition_key)
    if correlation_id:
        query = query.where(StoredEvent.correlation_id == correlation_id)
        count_query = count_query.where(StoredEvent.correlation_id == correlation_id)
    
    # Get total count
    total = await db.scalar(count_query) or 0
    
    # Apply pagination and ordering
    query = query.order_by(StoredEvent.event_time.desc())
    query = query.offset(pagination.offset).limit(pagination.limit)
    
    # Execute query
    result = await db.execute(query)
    events = result.scalars().all()
    
    return EventListResponse(
        total=total,
        limit=pagination.limit,
        offset=pagination.offset,
        events=[
            EventResponse(
                id=e.id,
                event_id=e.event_id,
                source=e.source,
                type=e.event_type,
                data=e.data,
                priority=e.priority,
                status=e.status,
                correlation_id=e.correlation_id,
                partition_key=e.partition_key,
                retry_count=e.retry_count,
                event_time=e.event_time,
                processed_at=e.processed_at,
            )
            for e in events
        ],
    )


@router.get(
    "/{event_id}",
    response_model=EventResponse,
    summary="Get event by ID",
    description="Retrieve a specific event by its ID.",
)
async def get_event(
    event_id: UUID,
    db: DatabaseSession,
) -> EventResponse:
    """Get a specific event by ID."""
    query = select(StoredEvent).where(StoredEvent.event_id == event_id)
    result = await db.execute(query)
    event = result.scalar_one_or_none()
    
    if not event:
        raise HTTPException(
            status_code=status.HTTP_404_NOT_FOUND,
            detail=f"Event {event_id} not found",
        )
    
    return EventResponse(
        id=event.id,
        event_id=event.event_id,
        source=event.source,
        type=event.event_type,
        data=event.data,
        priority=event.priority,
        status=event.status,
        correlation_id=event.correlation_id,
        partition_key=event.partition_key,
        retry_count=event.retry_count,
        event_time=event.event_time,
        processed_at=event.processed_at,
    )


@router.get(
    "/types/summary",
    summary="Get event type summary",
    description="Get a summary of event counts by type.",
)
async def get_event_type_summary(
    db: DatabaseSession,
) -> dict[str, Any]:
    """Get summary of events grouped by type."""
    query = (
        select(
            StoredEvent.event_type,
            func.count(StoredEvent.id).label("count"),
        )
        .group_by(StoredEvent.event_type)
        .order_by(func.count(StoredEvent.id).desc())
    )
    
    result = await db.execute(query)
    rows = result.all()
    
    return {
        "types": [
            {"type": row.event_type, "count": row.count}
            for row in rows
        ],
        "total_types": len(rows),
    }


# ============================================================================
# Helpers
# ============================================================================

def _get_topic_for_event(event_type: str) -> str:
    """
    Determine the topic for an event based on its type.
    
    Event types follow the format: category.action (e.g., user.created)
    Topics are derived from the category.
    """
    if "." in event_type:
        category = event_type.split(".")[0]
        return f"events:{category}"
    return "events:general"
