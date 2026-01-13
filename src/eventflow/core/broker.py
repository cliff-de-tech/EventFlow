"""
EventFlow Message Broker

Provides an abstraction layer over message brokers (Redis Streams)
for publishing and consuming events.
"""

import asyncio
import json
from abc import ABC, abstractmethod
from datetime import datetime
from typing import Any, AsyncIterator, Callable
from uuid import UUID

import redis.asyncio as redis
import structlog

from eventflow.config import settings
from eventflow.schemas import EventPriority, RawEvent

logger = structlog.get_logger()


class MessageBroker(ABC):
    """Abstract base class for message brokers."""
    
    @abstractmethod
    async def connect(self) -> None:
        """Establish connection to the broker."""
        pass
    
    @abstractmethod
    async def disconnect(self) -> None:
        """Close connection to the broker."""
        pass
    
    @abstractmethod
    async def publish(self, topic: str, event: RawEvent) -> str:
        """Publish an event to a topic. Returns message ID."""
        pass
    
    @abstractmethod
    async def publish_batch(self, topic: str, events: list[RawEvent]) -> list[str]:
        """Publish multiple events to a topic. Returns message IDs."""
        pass
    
    @abstractmethod
    async def subscribe(
        self,
        topics: list[str],
        group: str,
        consumer: str,
    ) -> AsyncIterator[tuple[str, str, RawEvent]]:
        """
        Subscribe to topics as part of a consumer group.
        Yields (topic, message_id, event) tuples.
        """
        pass
    
    @abstractmethod
    async def acknowledge(self, topic: str, group: str, message_id: str) -> None:
        """Acknowledge successful processing of a message."""
        pass
    
    @abstractmethod
    async def get_pending_count(self, topic: str, group: str) -> int:
        """Get count of pending messages for a consumer group."""
        pass


class RedisStreamBroker(MessageBroker):
    """
    Redis Streams-based message broker implementation.
    
    Redis Streams provide:
    - Persistent message storage
    - Consumer groups for load balancing
    - Message acknowledgment
    - Automatic message ID generation
    - Efficient range queries
    """
    
    def __init__(
        self,
        url: str | None = None,
        max_connections: int | None = None,
    ):
        self.url = url or str(settings.redis_url)
        self.max_connections = max_connections or settings.redis_max_connections
        self._pool: redis.ConnectionPool | None = None
        self._client: redis.Redis | None = None
        self._connected = False
    
    @property
    def client(self) -> redis.Redis:
        """Get Redis client, raising if not connected."""
        if self._client is None:
            raise RuntimeError("Broker not connected. Call connect() first.")
        return self._client
    
    async def connect(self) -> None:
        """Establish connection to Redis."""
        if self._connected:
            return
        
        logger.info("Connecting to Redis", url=self.url)
        
        self._pool = redis.ConnectionPool.from_url(
            self.url,
            max_connections=self.max_connections,
            decode_responses=True,
        )
        self._client = redis.Redis(connection_pool=self._pool)
        
        # Verify connection
        await self._client.ping()
        self._connected = True
        
        logger.info("Connected to Redis successfully")
    
    async def disconnect(self) -> None:
        """Close Redis connection."""
        if self._client:
            await self._client.close()
            self._client = None
        if self._pool:
            await self._pool.disconnect()
            self._pool = None
        self._connected = False
        logger.info("Disconnected from Redis")
    
    def _serialize_event(self, event: RawEvent) -> dict[str, str]:
        """Serialize event to Redis-compatible format."""
        return {
            "metadata": event.metadata.model_dump_json(),
            "data": json.dumps(event.data),
        }
    
    def _deserialize_event(self, data: dict[str, str]) -> RawEvent:
        """Deserialize event from Redis format."""
        from eventflow.schemas.events import EventMetadata
        
        metadata = EventMetadata.model_validate_json(data["metadata"])
        event_data = json.loads(data["data"])
        return RawEvent(metadata=metadata, data=event_data)
    
    async def _ensure_consumer_group(self, topic: str, group: str) -> None:
        """Ensure consumer group exists for a topic."""
        try:
            await self.client.xgroup_create(
                name=topic,
                groupname=group,
                id="0",  # Start from beginning
                mkstream=True,  # Create stream if not exists
            )
            logger.debug("Created consumer group", topic=topic, group=group)
        except redis.ResponseError as e:
            if "BUSYGROUP" not in str(e):
                raise
            # Group already exists, which is fine
    
    async def publish(self, topic: str, event: RawEvent) -> str:
        """
        Publish an event to a Redis Stream.
        
        Args:
            topic: Stream name (topic)
            event: Event to publish
            
        Returns:
            Message ID assigned by Redis
        """
        data = self._serialize_event(event)
        message_id = await self.client.xadd(topic, data)
        
        logger.debug(
            "Published event",
            topic=topic,
            message_id=message_id,
            event_type=event.metadata.type,
            event_id=str(event.metadata.id),
        )
        
        return message_id
    
    async def publish_batch(self, topic: str, events: list[RawEvent]) -> list[str]:
        """
        Publish multiple events to a Redis Stream efficiently.
        
        Uses pipelining for better performance.
        """
        if not events:
            return []
        
        pipe = self.client.pipeline()
        for event in events:
            data = self._serialize_event(event)
            pipe.xadd(topic, data)
        
        results = await pipe.execute()
        
        logger.info(
            "Published event batch",
            topic=topic,
            count=len(events),
        )
        
        return results
    
    async def subscribe(
        self,
        topics: list[str],
        group: str,
        consumer: str,
    ) -> AsyncIterator[tuple[str, str, RawEvent]]:
        """
        Subscribe to topics and yield events.
        
        Args:
            topics: List of stream names to subscribe to
            group: Consumer group name
            consumer: Unique consumer identifier within the group
            
        Yields:
            Tuples of (topic, message_id, event)
        """
        # Ensure consumer groups exist
        for topic in topics:
            await self._ensure_consumer_group(topic, group)
        
        logger.info(
            "Starting subscription",
            topics=topics,
            group=group,
            consumer=consumer,
        )
        
        # Build streams dict for XREADGROUP
        streams = {topic: ">" for topic in topics}
        
        while True:
            try:
                # Read new messages
                results = await self.client.xreadgroup(
                    groupname=group,
                    consumername=consumer,
                    streams=streams,
                    count=settings.consumer_prefetch_count,
                    block=1000,  # Block for 1 second
                )
                
                if not results:
                    continue
                
                for topic, messages in results:
                    for message_id, data in messages:
                        try:
                            event = self._deserialize_event(data)
                            yield topic, message_id, event
                        except Exception as e:
                            logger.error(
                                "Failed to deserialize event",
                                topic=topic,
                                message_id=message_id,
                                error=str(e),
                            )
                            # Acknowledge to prevent infinite loop on bad messages
                            await self.acknowledge(topic, group, message_id)
                            
            except asyncio.CancelledError:
                logger.info("Subscription cancelled")
                break
            except Exception as e:
                logger.error("Subscription error", error=str(e))
                await asyncio.sleep(1)  # Back off on errors
    
    async def acknowledge(self, topic: str, group: str, message_id: str) -> None:
        """Acknowledge successful processing of a message."""
        await self.client.xack(topic, group, message_id)
        logger.debug(
            "Acknowledged message",
            topic=topic,
            group=group,
            message_id=message_id,
        )
    
    async def get_pending_count(self, topic: str, group: str) -> int:
        """Get count of pending messages for a consumer group."""
        try:
            info = await self.client.xpending(topic, group)
            return info.get("pending", 0) if info else 0
        except Exception:
            return 0
    
    async def get_stream_info(self, topic: str) -> dict[str, Any]:
        """Get information about a stream."""
        try:
            info = await self.client.xinfo_stream(topic)
            return info
        except Exception:
            return {}
    
    async def trim_stream(
        self,
        topic: str,
        max_length: int | None = None,
        min_id: str | None = None,
    ) -> int:
        """
        Trim a stream to manage memory.
        
        Returns number of entries deleted.
        """
        if max_length is not None:
            return await self.client.xtrim(topic, maxlen=max_length, approximate=True)
        elif min_id is not None:
            return await self.client.xtrim(topic, minid=min_id)
        return 0


# Priority queues implementation
class PriorityBroker:
    """
    Wraps a message broker to support priority-based message routing.
    
    Events are published to priority-specific streams and consumed
    in priority order.
    """
    
    PRIORITY_SUFFIXES = {
        EventPriority.CRITICAL: ":critical",
        EventPriority.HIGH: ":high",
        EventPriority.NORMAL: ":normal",
        EventPriority.LOW: ":low",
    }
    
    def __init__(self, broker: MessageBroker):
        self.broker = broker
    
    def _get_priority_topic(self, base_topic: str, priority: EventPriority) -> str:
        """Get the priority-specific topic name."""
        return f"{base_topic}{self.PRIORITY_SUFFIXES[priority]}"
    
    def _get_all_priority_topics(self, base_topic: str) -> list[str]:
        """Get all priority topics in priority order."""
        return [
            self._get_priority_topic(base_topic, EventPriority.CRITICAL),
            self._get_priority_topic(base_topic, EventPriority.HIGH),
            self._get_priority_topic(base_topic, EventPriority.NORMAL),
            self._get_priority_topic(base_topic, EventPriority.LOW),
        ]
    
    async def publish(self, base_topic: str, event: RawEvent) -> str:
        """Publish event to the appropriate priority queue."""
        topic = self._get_priority_topic(base_topic, event.metadata.priority)
        return await self.broker.publish(topic, event)
    
    async def subscribe(
        self,
        base_topic: str,
        group: str,
        consumer: str,
    ) -> AsyncIterator[tuple[str, str, RawEvent]]:
        """Subscribe to all priority queues in priority order."""
        topics = self._get_all_priority_topics(base_topic)
        async for topic, message_id, event in self.broker.subscribe(topics, group, consumer):
            yield topic, message_id, event


# Global broker instance
_broker: RedisStreamBroker | None = None


async def get_broker() -> RedisStreamBroker:
    """Get or create the global broker instance."""
    global _broker
    if _broker is None:
        _broker = RedisStreamBroker()
        await _broker.connect()
    return _broker


async def close_broker() -> None:
    """Close the global broker instance."""
    global _broker
    if _broker is not None:
        await _broker.disconnect()
        _broker = None
