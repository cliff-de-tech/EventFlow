"""
EventFlow Repository Layer

Data access patterns for event storage and retrieval.
"""

from datetime import datetime, timedelta
from typing import Any, Sequence
from uuid import UUID

from sqlalchemy import delete, func, select, update
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.models import (
    DeadLetterEvent,
    EventConsumerOffset,
    EventMetrics,
    StoredEvent,
    Subscription,
)
from eventflow.schemas import EventStatus

logger = structlog.get_logger()


class EventRepository:
    """
    Repository for event storage operations.
    
    Provides a clean interface for event CRUD operations.
    """
    
    def __init__(self, session: AsyncSession):
        self.session = session
    
    async def create(self, event: StoredEvent) -> StoredEvent:
        """Create a new event record."""
        self.session.add(event)
        await self.session.flush()
        return event
    
    async def create_many(self, events: list[StoredEvent]) -> list[StoredEvent]:
        """Create multiple event records."""
        self.session.add_all(events)
        await self.session.flush()
        return events
    
    async def get_by_id(self, event_id: UUID) -> StoredEvent | None:
        """Get an event by its ID."""
        query = select(StoredEvent).where(StoredEvent.event_id == event_id)
        result = await self.session.execute(query)
        return result.scalar_one_or_none()
    
    async def get_by_correlation_id(self, correlation_id: UUID) -> Sequence[StoredEvent]:
        """Get all events with a specific correlation ID."""
        query = (
            select(StoredEvent)
            .where(StoredEvent.correlation_id == correlation_id)
            .order_by(StoredEvent.event_time)
        )
        result = await self.session.execute(query)
        return result.scalars().all()
    
    async def list_events(
        self,
        event_type: str | None = None,
        source: str | None = None,
        status: EventStatus | None = None,
        start_time: datetime | None = None,
        end_time: datetime | None = None,
        partition_key: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[Sequence[StoredEvent], int]:
        """
        List events with filtering and pagination.
        
        Returns:
            Tuple of (events, total_count)
        """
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
            query = query.where(StoredEvent.status == status.value)
            count_query = count_query.where(StoredEvent.status == status.value)
        if start_time:
            query = query.where(StoredEvent.event_time >= start_time)
            count_query = count_query.where(StoredEvent.event_time >= start_time)
        if end_time:
            query = query.where(StoredEvent.event_time <= end_time)
            count_query = count_query.where(StoredEvent.event_time <= end_time)
        if partition_key:
            query = query.where(StoredEvent.partition_key == partition_key)
            count_query = count_query.where(StoredEvent.partition_key == partition_key)
        
        # Get total count
        total = await self.session.scalar(count_query) or 0
        
        # Apply pagination
        query = query.order_by(StoredEvent.event_time.desc())
        query = query.offset(offset).limit(limit)
        
        result = await self.session.execute(query)
        events = result.scalars().all()
        
        return events, total
    
    async def update_status(
        self,
        event_id: UUID,
        status: EventStatus,
        processed_at: datetime | None = None,
        last_error: str | None = None,
    ) -> bool:
        """Update event status."""
        values: dict[str, Any] = {"status": status.value}
        if processed_at:
            values["processed_at"] = processed_at
        if last_error:
            values["last_error"] = last_error
        
        stmt = (
            update(StoredEvent)
            .where(StoredEvent.event_id == event_id)
            .values(**values)
        )
        result = await self.session.execute(stmt)
        return result.rowcount > 0
    
    async def increment_retry(self, event_id: UUID) -> bool:
        """Increment retry count for an event."""
        stmt = (
            update(StoredEvent)
            .where(StoredEvent.event_id == event_id)
            .values(retry_count=StoredEvent.retry_count + 1)
        )
        result = await self.session.execute(stmt)
        return result.rowcount > 0
    
    async def delete_old_events(
        self,
        older_than: datetime,
        status: EventStatus | None = None,
    ) -> int:
        """
        Delete events older than specified date.
        
        Returns:
            Number of deleted events.
        """
        stmt = delete(StoredEvent).where(StoredEvent.event_time < older_than)
        
        if status:
            stmt = stmt.where(StoredEvent.status == status.value)
        
        result = await self.session.execute(stmt)
        return result.rowcount
    
    async def get_event_counts_by_type(self) -> dict[str, int]:
        """Get event counts grouped by type."""
        query = (
            select(
                StoredEvent.event_type,
                func.count(StoredEvent.id).label("count"),
            )
            .group_by(StoredEvent.event_type)
        )
        result = await self.session.execute(query)
        return {row.event_type: row.count for row in result.all()}
    
    async def get_event_counts_by_status(self) -> dict[str, int]:
        """Get event counts grouped by status."""
        query = (
            select(
                StoredEvent.status,
                func.count(StoredEvent.id).label("count"),
            )
            .group_by(StoredEvent.status)
        )
        result = await self.session.execute(query)
        return {row.status: row.count for row in result.all()}


class DLQRepository:
    """Repository for dead letter queue operations."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
    
    async def create(self, dlq_event: DeadLetterEvent) -> DeadLetterEvent:
        """Create a DLQ event."""
        self.session.add(dlq_event)
        await self.session.flush()
        return dlq_event
    
    async def get_by_id(self, dlq_id: UUID) -> DeadLetterEvent | None:
        """Get a DLQ event by ID."""
        query = select(DeadLetterEvent).where(DeadLetterEvent.id == dlq_id)
        result = await self.session.execute(query)
        return result.scalar_one_or_none()
    
    async def list_unresolved(
        self,
        event_type: str | None = None,
        limit: int = 100,
        offset: int = 0,
    ) -> tuple[Sequence[DeadLetterEvent], int]:
        """List unresolved DLQ events."""
        query = select(DeadLetterEvent).where(DeadLetterEvent.is_resolved == False)
        count_query = select(func.count(DeadLetterEvent.id)).where(
            DeadLetterEvent.is_resolved == False
        )
        
        if event_type:
            query = query.where(DeadLetterEvent.event_type == event_type)
            count_query = count_query.where(DeadLetterEvent.event_type == event_type)
        
        total = await self.session.scalar(count_query) or 0
        
        query = query.order_by(DeadLetterEvent.created_at.desc())
        query = query.offset(offset).limit(limit)
        
        result = await self.session.execute(query)
        events = result.scalars().all()
        
        return events, total
    
    async def resolve(
        self,
        dlq_id: UUID,
        resolved_by: str,
        resolution_notes: str | None = None,
    ) -> bool:
        """Mark a DLQ event as resolved."""
        stmt = (
            update(DeadLetterEvent)
            .where(DeadLetterEvent.id == dlq_id)
            .values(
                is_resolved=True,
                resolved_at=datetime.utcnow(),
                resolved_by=resolved_by,
                resolution_notes=resolution_notes,
            )
        )
        result = await self.session.execute(stmt)
        return result.rowcount > 0
    
    async def delete_old_resolved(self, older_than_days: int = 7) -> int:
        """Delete old resolved DLQ events."""
        cutoff = datetime.utcnow() - timedelta(days=older_than_days)
        stmt = delete(DeadLetterEvent).where(
            DeadLetterEvent.is_resolved == True,
            DeadLetterEvent.resolved_at < cutoff,
        )
        result = await self.session.execute(stmt)
        return result.rowcount


class ConsumerOffsetRepository:
    """Repository for consumer offset tracking."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
    
    async def get_offset(
        self,
        consumer_group: str,
        topic: str,
        partition: int = 0,
    ) -> EventConsumerOffset | None:
        """Get consumer offset for a topic."""
        query = select(EventConsumerOffset).where(
            EventConsumerOffset.consumer_group == consumer_group,
            EventConsumerOffset.topic == topic,
            EventConsumerOffset.partition == partition,
        )
        result = await self.session.execute(query)
        return result.scalar_one_or_none()
    
    async def update_offset(
        self,
        consumer_group: str,
        topic: str,
        last_event_id: UUID,
        last_event_time: datetime,
        partition: int = 0,
    ) -> EventConsumerOffset:
        """Update or create consumer offset."""
        offset = await self.get_offset(consumer_group, topic, partition)
        
        if offset:
            offset.last_event_id = last_event_id
            offset.last_event_time = last_event_time
            offset.events_processed += 1
        else:
            offset = EventConsumerOffset(
                consumer_group=consumer_group,
                topic=topic,
                partition=partition,
                last_event_id=last_event_id,
                last_event_time=last_event_time,
                events_processed=1,
            )
            self.session.add(offset)
        
        await self.session.flush()
        return offset


class SubscriptionRepository:
    """Repository for subscription management."""
    
    def __init__(self, session: AsyncSession):
        self.session = session
    
    async def create(self, subscription: Subscription) -> Subscription:
        """Create a subscription."""
        self.session.add(subscription)
        await self.session.flush()
        return subscription
    
    async def get_by_name(self, name: str) -> Subscription | None:
        """Get subscription by name."""
        query = select(Subscription).where(Subscription.name == name)
        result = await self.session.execute(query)
        return result.scalar_one_or_none()
    
    async def list_active(
        self,
        consumer_group: str | None = None,
    ) -> Sequence[Subscription]:
        """List active subscriptions."""
        query = select(Subscription).where(Subscription.is_active == True)
        
        if consumer_group:
            query = query.where(Subscription.consumer_group == consumer_group)
        
        result = await self.session.execute(query)
        return result.scalars().all()
    
    async def get_subscriptions_for_event(
        self,
        event_type: str,
        source: str,
    ) -> Sequence[Subscription]:
        """Get subscriptions that should receive an event."""
        query = select(Subscription).where(
            Subscription.is_active == True,
        )
        
        result = await self.session.execute(query)
        subscriptions = result.scalars().all()
        
        # Filter by event type and source
        matching = []
        for sub in subscriptions:
            type_match = not sub.event_types or event_type in sub.event_types
            source_match = not sub.sources or source in sub.sources
            
            if type_match and source_match:
                matching.append(sub)
        
        return matching
