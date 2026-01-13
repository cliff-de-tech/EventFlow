"""
EventFlow Event Producer

High-level API for publishing events to the message broker.
Provides batching, validation, and error handling.
"""

import asyncio
from collections import defaultdict
from datetime import datetime
from typing import Any
from uuid import UUID, uuid4

import structlog

from eventflow.config import settings
from eventflow.core.broker import RedisStreamBroker, get_broker
from eventflow.schemas import (
    EventFactory,
    EventPriority,
    RawEvent,
)

logger = structlog.get_logger()


class EventProducer:
    """
    High-performance event producer with batching support.
    
    Features:
    - Automatic batching for high throughput
    - Configurable flush intervals
    - Async/await friendly
    - Error callbacks for failed publishes
    
    Example:
        producer = EventProducer(source="my-service")
        await producer.start()
        
        # Publish single event
        await producer.publish("events", event)
        
        # Publish with batching
        producer.enqueue("events", event)
        
        await producer.stop()
    """
    
    def __init__(
        self,
        source: str,
        broker: RedisStreamBroker | None = None,
        batch_size: int | None = None,
        flush_interval_ms: int | None = None,
        on_error: callable | None = None,
    ):
        """
        Initialize the event producer.
        
        Args:
            source: Source identifier for events
            broker: Optional broker instance (uses global if not provided)
            batch_size: Max events before auto-flush
            flush_interval_ms: Max time before auto-flush
            on_error: Callback for publish errors
        """
        self.source = source
        self._broker = broker
        self.batch_size = batch_size or settings.event_batch_size
        self.flush_interval_ms = flush_interval_ms or settings.event_flush_interval_ms
        self.on_error = on_error
        
        # Event factory for creating events
        self.factory = EventFactory(source=source)
        
        # Batching state
        self._buffers: dict[str, list[RawEvent]] = defaultdict(list)
        self._flush_task: asyncio.Task | None = None
        self._running = False
        self._lock = asyncio.Lock()
        
        # Metrics
        self._published_count = 0
        self._error_count = 0
    
    @property
    async def broker(self) -> RedisStreamBroker:
        """Get the broker instance."""
        if self._broker is None:
            self._broker = await get_broker()
        return self._broker
    
    async def start(self) -> None:
        """Start the producer and background flush task."""
        if self._running:
            return
        
        self._running = True
        self._flush_task = asyncio.create_task(self._flush_loop())
        logger.info("Event producer started", source=self.source)
    
    async def stop(self) -> None:
        """Stop the producer and flush remaining events."""
        if not self._running:
            return
        
        self._running = False
        
        if self._flush_task:
            self._flush_task.cancel()
            try:
                await self._flush_task
            except asyncio.CancelledError:
                pass
        
        # Final flush
        await self.flush_all()
        logger.info(
            "Event producer stopped",
            source=self.source,
            published=self._published_count,
            errors=self._error_count,
        )
    
    async def _flush_loop(self) -> None:
        """Background task to periodically flush buffers."""
        interval = self.flush_interval_ms / 1000.0
        
        while self._running:
            try:
                await asyncio.sleep(interval)
                await self.flush_all()
            except asyncio.CancelledError:
                break
            except Exception as e:
                logger.error("Flush loop error", error=str(e))
    
    async def flush_all(self) -> None:
        """Flush all buffered events to their topics."""
        async with self._lock:
            for topic, events in list(self._buffers.items()):
                if events:
                    await self._flush_buffer(topic)
    
    async def _flush_buffer(self, topic: str) -> None:
        """Flush a single topic's buffer."""
        events = self._buffers[topic]
        if not events:
            return
        
        self._buffers[topic] = []
        
        try:
            broker = await self.broker
            await broker.publish_batch(topic, events)
            self._published_count += len(events)
            
            logger.debug(
                "Flushed event batch",
                topic=topic,
                count=len(events),
            )
        except Exception as e:
            self._error_count += len(events)
            logger.error(
                "Failed to publish batch",
                topic=topic,
                count=len(events),
                error=str(e),
            )
            
            if self.on_error:
                for event in events:
                    self.on_error(event, e)
    
    def enqueue(self, topic: str, event: RawEvent) -> None:
        """
        Add event to the buffer for batched publishing.
        
        The event will be published when:
        - Buffer reaches batch_size
        - flush_interval_ms has elapsed
        - flush() or flush_all() is called
        
        Args:
            topic: Target topic/stream
            event: Event to publish
        """
        self._buffers[topic].append(event)
        
        # Auto-flush if buffer is full
        if len(self._buffers[topic]) >= self.batch_size:
            asyncio.create_task(self._flush_buffer(topic))
    
    async def publish(self, topic: str, event: RawEvent) -> str:
        """
        Publish event immediately (bypassing buffer).
        
        Args:
            topic: Target topic/stream
            event: Event to publish
            
        Returns:
            Message ID from the broker
        """
        try:
            broker = await self.broker
            message_id = await broker.publish(topic, event)
            self._published_count += 1
            return message_id
        except Exception as e:
            self._error_count += 1
            logger.error(
                "Failed to publish event",
                topic=topic,
                event_type=event.metadata.type,
                error=str(e),
            )
            if self.on_error:
                self.on_error(event, e)
            raise
    
    async def publish_many(self, topic: str, events: list[RawEvent]) -> list[str]:
        """
        Publish multiple events immediately.
        
        Args:
            topic: Target topic/stream
            events: Events to publish
            
        Returns:
            List of message IDs
        """
        try:
            broker = await self.broker
            message_ids = await broker.publish_batch(topic, events)
            self._published_count += len(events)
            return message_ids
        except Exception as e:
            self._error_count += len(events)
            logger.error(
                "Failed to publish events",
                topic=topic,
                count=len(events),
                error=str(e),
            )
            raise
    
    # Convenience methods for creating and publishing events
    
    async def emit_user_event(
        self,
        topic: str,
        event_type: str,
        user_id: str,
        data: dict[str, Any],
        priority: EventPriority = EventPriority.NORMAL,
    ) -> str:
        """Emit a user-related event."""
        from eventflow.schemas.events import EventMetadata
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=event_type,
                priority=priority,
                partition_key=user_id,
            ),
            data={"user_id": user_id, **data},
        )
        return await self.publish(topic, event)
    
    async def emit_system_event(
        self,
        topic: str,
        event_type: str,
        data: dict[str, Any],
        priority: EventPriority = EventPriority.HIGH,
    ) -> str:
        """Emit a system event."""
        from eventflow.schemas.events import EventMetadata
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=event_type,
                priority=priority,
            ),
            data=data,
        )
        return await self.publish(topic, event)
    
    async def emit_business_event(
        self,
        topic: str,
        event_type: str,
        entity_id: str,
        data: dict[str, Any],
        priority: EventPriority = EventPriority.NORMAL,
    ) -> str:
        """Emit a business domain event."""
        from eventflow.schemas.events import EventMetadata
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=event_type,
                priority=priority,
                partition_key=entity_id,
            ),
            data={"entity_id": entity_id, **data},
        )
        return await self.publish(topic, event)
    
    def get_stats(self) -> dict[str, Any]:
        """Get producer statistics."""
        buffered = sum(len(events) for events in self._buffers.values())
        return {
            "source": self.source,
            "published_count": self._published_count,
            "error_count": self._error_count,
            "buffered_count": buffered,
            "buffer_topics": list(self._buffers.keys()),
            "running": self._running,
        }


class ProducerPool:
    """
    Pool of producers for high-concurrency scenarios.
    
    Distributes publishing load across multiple producer instances.
    """
    
    def __init__(
        self,
        source: str,
        pool_size: int = 4,
        **producer_kwargs: Any,
    ):
        self.source = source
        self.pool_size = pool_size
        self._producers: list[EventProducer] = []
        self._index = 0
        self._lock = asyncio.Lock()
        self._producer_kwargs = producer_kwargs
    
    async def start(self) -> None:
        """Start all producers in the pool."""
        for i in range(self.pool_size):
            producer = EventProducer(
                source=f"{self.source}-{i}",
                **self._producer_kwargs,
            )
            await producer.start()
            self._producers.append(producer)
        
        logger.info("Producer pool started", size=self.pool_size)
    
    async def stop(self) -> None:
        """Stop all producers in the pool."""
        for producer in self._producers:
            await producer.stop()
        self._producers.clear()
        logger.info("Producer pool stopped")
    
    def _get_producer(self) -> EventProducer:
        """Get the next producer (round-robin)."""
        producer = self._producers[self._index]
        self._index = (self._index + 1) % len(self._producers)
        return producer
    
    async def publish(self, topic: str, event: RawEvent) -> str:
        """Publish event using a pool producer."""
        return await self._get_producer().publish(topic, event)
    
    def enqueue(self, topic: str, event: RawEvent) -> None:
        """Enqueue event using a pool producer."""
        self._get_producer().enqueue(topic, event)
