"""
EventFlow Event Consumer

High-level consumer for processing events from the message broker.
Provides automatic retry, error handling, and dead letter queue support.
"""

import asyncio
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, Callable, Awaitable
from uuid import UUID

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.config import settings
from eventflow.core.broker import RedisStreamBroker, get_broker
from eventflow.models import DeadLetterEvent, StoredEvent
from eventflow.persistence.database import async_session_factory
from eventflow.schemas import EventStatus, RawEvent

logger = structlog.get_logger()


# Type for event handlers
EventHandler = Callable[[RawEvent], Awaitable[None]]


class EventConsumer:
    """
    Event consumer with automatic retry and DLQ support.
    
    Features:
    - Consumer group support for horizontal scaling
    - Automatic message acknowledgment
    - Configurable retry with exponential backoff
    - Dead letter queue for failed messages
    - Graceful shutdown
    
    Example:
        consumer = EventConsumer(
            group="my-service",
            topics=["events:user", "events:system"],
        )
        
        @consumer.handler("user.created")
        async def handle_user_created(event: RawEvent):
            print(f"User created: {event.data}")
        
        await consumer.start()
    """
    
    def __init__(
        self,
        group: str,
        topics: list[str],
        consumer_id: str | None = None,
        broker: RedisStreamBroker | None = None,
        max_retries: int | None = None,
        retry_delay_base_ms: int | None = None,
        retry_delay_max_ms: int | None = None,
    ):
        """
        Initialize the event consumer.
        
        Args:
            group: Consumer group name
            topics: List of topics to consume from
            consumer_id: Unique consumer identifier (generated if not provided)
            broker: Optional broker instance
            max_retries: Max retry attempts before DLQ
            retry_delay_base_ms: Base delay for exponential backoff
            retry_delay_max_ms: Maximum retry delay
        """
        self.group = group
        self.topics = topics
        self.consumer_id = consumer_id or f"{group}-{datetime.utcnow().timestamp()}"
        self._broker = broker
        
        self.max_retries = max_retries or settings.max_retries
        self.retry_delay_base_ms = retry_delay_base_ms or settings.retry_delay_base_ms
        self.retry_delay_max_ms = retry_delay_max_ms or settings.retry_delay_max_ms
        
        # Handler registry
        self._handlers: dict[str, EventHandler] = {}
        self._default_handler: EventHandler | None = None
        
        # State
        self._running = False
        self._tasks: list[asyncio.Task] = []
        
        # Metrics
        self._processed_count = 0
        self._error_count = 0
        self._dlq_count = 0
    
    @property
    async def broker(self) -> RedisStreamBroker:
        """Get the broker instance."""
        if self._broker is None:
            self._broker = await get_broker()
        return self._broker
    
    def handler(self, event_type: str) -> Callable[[EventHandler], EventHandler]:
        """
        Decorator to register a handler for a specific event type.
        
        Example:
            @consumer.handler("user.created")
            async def handle_user_created(event: RawEvent):
                ...
        """
        def decorator(func: EventHandler) -> EventHandler:
            self._handlers[event_type] = func
            logger.info("Registered handler", event_type=event_type, handler=func.__name__)
            return func
        return decorator
    
    def default_handler(self, func: EventHandler) -> EventHandler:
        """
        Decorator to register a default handler for unhandled event types.
        
        Example:
            @consumer.default_handler
            async def handle_default(event: RawEvent):
                logger.info(f"Unhandled event: {event.metadata.type}")
        """
        self._default_handler = func
        logger.info("Registered default handler", handler=func.__name__)
        return func
    
    def register_handler(self, event_type: str, handler: EventHandler) -> None:
        """Register a handler programmatically."""
        self._handlers[event_type] = handler
        logger.info("Registered handler", event_type=event_type)
    
    async def start(self) -> None:
        """Start consuming events."""
        if self._running:
            return
        
        self._running = True
        
        logger.info(
            "Starting event consumer",
            group=self.group,
            consumer_id=self.consumer_id,
            topics=self.topics,
            handlers=list(self._handlers.keys()),
        )
        
        # Start the consumption loop
        task = asyncio.create_task(self._consume_loop())
        self._tasks.append(task)
    
    async def stop(self) -> None:
        """Stop consuming events gracefully."""
        if not self._running:
            return
        
        self._running = False
        
        # Cancel all tasks
        for task in self._tasks:
            task.cancel()
            try:
                await task
            except asyncio.CancelledError:
                pass
        
        self._tasks.clear()
        
        logger.info(
            "Event consumer stopped",
            group=self.group,
            consumer_id=self.consumer_id,
            processed=self._processed_count,
            errors=self._error_count,
            dlq=self._dlq_count,
        )
    
    async def _consume_loop(self) -> None:
        """Main consumption loop."""
        broker = await self.broker
        
        async for topic, message_id, event in broker.subscribe(
            self.topics,
            self.group,
            self.consumer_id,
        ):
            if not self._running:
                break
            
            try:
                await self._process_event(topic, message_id, event)
            except Exception as e:
                logger.error(
                    "Unexpected error in consume loop",
                    error=str(e),
                    topic=topic,
                    message_id=message_id,
                )
    
    async def _process_event(
        self,
        topic: str,
        message_id: str,
        event: RawEvent,
    ) -> None:
        """Process a single event with retry logic."""
        event_type = event.metadata.type
        handler = self._handlers.get(event_type) or self._default_handler
        
        if not handler:
            logger.warning(
                "No handler for event type",
                event_type=event_type,
                event_id=str(event.metadata.id),
            )
            # Acknowledge to prevent blocking
            broker = await self.broker
            await broker.acknowledge(topic, self.group, message_id)
            return
        
        # Update status to processing
        await self._update_event_status(event.metadata.id, EventStatus.PROCESSING)
        
        retry_count = event.metadata.retry_count
        last_error: str | None = None
        
        while retry_count <= self.max_retries:
            try:
                # Execute handler
                await handler(event)
                
                # Success - acknowledge and update status
                broker = await self.broker
                await broker.acknowledge(topic, self.group, message_id)
                await self._update_event_status(
                    event.metadata.id,
                    EventStatus.COMPLETED,
                    processed_at=datetime.utcnow(),
                )
                
                self._processed_count += 1
                
                logger.debug(
                    "Event processed successfully",
                    event_type=event_type,
                    event_id=str(event.metadata.id),
                )
                return
                
            except Exception as e:
                retry_count += 1
                last_error = str(e)
                self._error_count += 1
                
                logger.warning(
                    "Event processing failed",
                    event_type=event_type,
                    event_id=str(event.metadata.id),
                    retry_count=retry_count,
                    max_retries=self.max_retries,
                    error=last_error,
                )
                
                if retry_count <= self.max_retries:
                    # Calculate exponential backoff
                    delay_ms = min(
                        self.retry_delay_base_ms * (2 ** (retry_count - 1)),
                        self.retry_delay_max_ms,
                    )
                    await asyncio.sleep(delay_ms / 1000.0)
        
        # Max retries exceeded - send to DLQ
        await self._send_to_dlq(event, last_error or "Unknown error", retry_count - 1)
        
        # Acknowledge original message
        broker = await self.broker
        await broker.acknowledge(topic, self.group, message_id)
        
        # Update status
        await self._update_event_status(
            event.metadata.id,
            EventStatus.DEAD_LETTERED,
            last_error=last_error,
        )
        
        self._dlq_count += 1
    
    async def _update_event_status(
        self,
        event_id: UUID,
        status: EventStatus,
        processed_at: datetime | None = None,
        last_error: str | None = None,
    ) -> None:
        """Update event status in the database."""
        try:
            async with async_session_factory() as session:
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
                await session.execute(stmt)
                await session.commit()
        except Exception as e:
            logger.error("Failed to update event status", error=str(e))
    
    async def _send_to_dlq(
        self,
        event: RawEvent,
        failure_reason: str,
        failure_count: int,
    ) -> None:
        """Send a failed event to the dead letter queue."""
        try:
            async with async_session_factory() as session:
                dlq_event = DeadLetterEvent(
                    original_event_id=event.metadata.id,
                    source=event.metadata.source,
                    event_type=event.metadata.type,
                    data=event.data,
                    failure_reason=failure_reason,
                    failure_count=failure_count,
                    last_attempt_at=datetime.utcnow(),
                    processing_history=[
                        {
                            "action": "moved_to_dlq",
                            "timestamp": datetime.utcnow().isoformat(),
                            "reason": failure_reason,
                        }
                    ],
                )
                session.add(dlq_event)
                await session.commit()
                
                logger.info(
                    "Event moved to DLQ",
                    event_id=str(event.metadata.id),
                    event_type=event.metadata.type,
                    failure_count=failure_count,
                )
        except Exception as e:
            logger.error("Failed to send event to DLQ", error=str(e))
    
    def get_stats(self) -> dict[str, Any]:
        """Get consumer statistics."""
        return {
            "group": self.group,
            "consumer_id": self.consumer_id,
            "topics": self.topics,
            "handlers": list(self._handlers.keys()),
            "running": self._running,
            "processed_count": self._processed_count,
            "error_count": self._error_count,
            "dlq_count": self._dlq_count,
        }


class BaseEventHandler(ABC):
    """
    Abstract base class for event handlers.
    
    Use this for more complex handlers that need state or dependencies.
    
    Example:
        class UserCreatedHandler(BaseEventHandler):
            def __init__(self, user_service: UserService):
                self.user_service = user_service
            
            @property
            def event_types(self) -> list[str]:
                return ["user.created", "user.updated"]
            
            async def handle(self, event: RawEvent) -> None:
                await self.user_service.process_user_event(event)
    """
    
    @property
    @abstractmethod
    def event_types(self) -> list[str]:
        """Event types this handler processes."""
        pass
    
    @abstractmethod
    async def handle(self, event: RawEvent) -> None:
        """Process an event."""
        pass
    
    def register(self, consumer: EventConsumer) -> None:
        """Register this handler with a consumer."""
        for event_type in self.event_types:
            consumer.register_handler(event_type, self.handle)


class ConsumerGroup:
    """
    Manages multiple consumers for different topics.
    
    Useful for organizing event processing in larger applications.
    """
    
    def __init__(self, name: str):
        self.name = name
        self._consumers: list[EventConsumer] = []
    
    def add_consumer(self, consumer: EventConsumer) -> None:
        """Add a consumer to the group."""
        self._consumers.append(consumer)
    
    def create_consumer(
        self,
        topics: list[str],
        **kwargs: Any,
    ) -> EventConsumer:
        """Create and add a new consumer."""
        consumer = EventConsumer(
            group=self.name,
            topics=topics,
            **kwargs,
        )
        self._consumers.append(consumer)
        return consumer
    
    async def start_all(self) -> None:
        """Start all consumers in the group."""
        for consumer in self._consumers:
            await consumer.start()
        logger.info("Consumer group started", name=self.name, count=len(self._consumers))
    
    async def stop_all(self) -> None:
        """Stop all consumers in the group."""
        for consumer in self._consumers:
            await consumer.stop()
        logger.info("Consumer group stopped", name=self.name)
    
    def get_stats(self) -> dict[str, Any]:
        """Get statistics for all consumers."""
        return {
            "name": self.name,
            "consumers": [c.get_stats() for c in self._consumers],
        }
