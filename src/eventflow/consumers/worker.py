"""
EventFlow Worker - Background Event Processor

Standalone worker process for consuming and processing events.
"""

import asyncio
import signal
from datetime import datetime
from typing import Any

import structlog

from eventflow.config import settings
from eventflow.consumers.consumer import EventConsumer
from eventflow.core.broker import close_broker
from eventflow.persistence.database import close_engine
from eventflow.schemas import RawEvent

logger = structlog.get_logger()


class EventWorker:
    """
    Background worker for processing events.
    
    Features:
    - Multiple topic subscriptions
    - Graceful shutdown handling
    - Built-in metrics and logging
    - Pluggable event handlers
    
    Example:
        worker = EventWorker(
            name="user-events-worker",
            topics=["events:user"],
        )
        
        @worker.on_event("user.created")
        async def handle_user_created(event):
            print(f"Processing: {event}")
        
        await worker.run()
    """
    
    def __init__(
        self,
        name: str,
        topics: list[str],
        consumer_group: str | None = None,
        concurrency: int = 1,
    ):
        """
        Initialize the worker.
        
        Args:
            name: Worker name for identification
            topics: Topics to consume from
            consumer_group: Consumer group name (defaults to worker name)
            concurrency: Number of concurrent consumers
        """
        self.name = name
        self.topics = topics
        self.consumer_group = consumer_group or name
        self.concurrency = concurrency
        
        self._consumers: list[EventConsumer] = []
        self._running = False
        self._shutdown_event = asyncio.Event()
        
        # Handler registry (shared across all consumers)
        self._handlers: dict[str, Any] = {}
        self._default_handler: Any = None
        
        # Metrics
        self._start_time: datetime | None = None
    
    def on_event(self, event_type: str):
        """Decorator to register an event handler."""
        def decorator(func):
            self._handlers[event_type] = func
            return func
        return decorator
    
    def on_default(self, func):
        """Decorator to register a default handler."""
        self._default_handler = func
        return func
    
    async def run(self) -> None:
        """Run the worker until shutdown signal."""
        self._start_time = datetime.utcnow()
        self._running = True
        
        # Setup signal handlers
        loop = asyncio.get_event_loop()
        for sig in (signal.SIGTERM, signal.SIGINT):
            loop.add_signal_handler(sig, self._handle_shutdown)
        
        logger.info(
            "Starting worker",
            name=self.name,
            topics=self.topics,
            concurrency=self.concurrency,
        )
        
        try:
            # Create and start consumers
            for i in range(self.concurrency):
                consumer = EventConsumer(
                    group=self.consumer_group,
                    topics=self.topics,
                    consumer_id=f"{self.name}-{i}",
                )
                
                # Register handlers
                for event_type, handler in self._handlers.items():
                    consumer.register_handler(event_type, handler)
                
                if self._default_handler:
                    consumer._default_handler = self._default_handler
                
                await consumer.start()
                self._consumers.append(consumer)
            
            # Wait for shutdown
            await self._shutdown_event.wait()
            
        finally:
            await self._cleanup()
    
    def _handle_shutdown(self) -> None:
        """Handle shutdown signals."""
        logger.info("Shutdown signal received", worker=self.name)
        self._shutdown_event.set()
    
    async def _cleanup(self) -> None:
        """Cleanup resources on shutdown."""
        logger.info("Shutting down worker", name=self.name)
        
        # Stop all consumers
        for consumer in self._consumers:
            await consumer.stop()
        
        # Close connections
        await close_broker()
        await close_engine()
        
        # Log final stats
        uptime = (datetime.utcnow() - self._start_time).total_seconds() if self._start_time else 0
        total_processed = sum(c._processed_count for c in self._consumers)
        total_errors = sum(c._error_count for c in self._consumers)
        
        logger.info(
            "Worker shutdown complete",
            name=self.name,
            uptime_seconds=uptime,
            total_processed=total_processed,
            total_errors=total_errors,
        )
    
    def get_stats(self) -> dict[str, Any]:
        """Get worker statistics."""
        uptime = (datetime.utcnow() - self._start_time).total_seconds() if self._start_time else 0
        
        return {
            "name": self.name,
            "topics": self.topics,
            "concurrency": self.concurrency,
            "running": self._running,
            "uptime_seconds": uptime,
            "consumers": [c.get_stats() for c in self._consumers],
        }


# Pre-built workers for common event types

class UserEventsWorker(EventWorker):
    """Worker specialized for user events."""
    
    def __init__(self, **kwargs):
        super().__init__(
            name="user-events-worker",
            topics=["events:user"],
            **kwargs,
        )
        
        # Register built-in handlers
        @self.on_event("user.created")
        async def handle_user_created(event: RawEvent):
            logger.info(
                "Processing user created event",
                user_id=event.data.get("user_id"),
                email=event.data.get("email"),
            )
            # Add your business logic here
        
        @self.on_event("user.login")
        async def handle_user_login(event: RawEvent):
            logger.info(
                "Processing user login event",
                user_id=event.data.get("user_id"),
                ip_address=event.data.get("ip_address"),
            )
            # Add your business logic here


class SystemEventsWorker(EventWorker):
    """Worker specialized for system events."""
    
    def __init__(self, **kwargs):
        super().__init__(
            name="system-events-worker",
            topics=["events:system"],
            **kwargs,
        )
        
        @self.on_event("system.error")
        async def handle_system_error(event: RawEvent):
            logger.error(
                "System error event received",
                service=event.data.get("service_name"),
                error_type=event.data.get("error_type"),
                message=event.data.get("error_message"),
            )
            # Add alerting logic here


class AnalyticsWorker(EventWorker):
    """Worker specialized for analytics events."""
    
    def __init__(self, **kwargs):
        super().__init__(
            name="analytics-worker",
            topics=["events:analytics"],
            **kwargs,
        )
        
        @self.on_default
        async def handle_analytics(event: RawEvent):
            logger.info(
                "Processing analytics event",
                event_type=event.metadata.type,
                session_id=event.data.get("session_id"),
            )
            # Add analytics processing logic here


async def run_worker(
    name: str,
    topics: list[str],
    handlers: dict[str, Any] | None = None,
) -> None:
    """
    Convenience function to run a worker.
    
    Example:
        asyncio.run(run_worker(
            name="my-worker",
            topics=["events:user"],
            handlers={
                "user.created": handle_user_created,
            }
        ))
    """
    worker = EventWorker(name=name, topics=topics)
    
    if handlers:
        for event_type, handler in handlers.items():
            worker._handlers[event_type] = handler
    
    await worker.run()
