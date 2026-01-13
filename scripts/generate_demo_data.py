"""
Demo Data Generator for EventFlow

Generates realistic demo events for testing and demonstration.
"""

import asyncio
import random
from datetime import datetime, timedelta
from typing import Any
from uuid import uuid4

from faker import Faker

from eventflow.core import EventProducer
from eventflow.schemas import (
    AnalyticsEventType,
    BusinessEventType,
    EventMetadata,
    EventPriority,
    RawEvent,
    SystemEventType,
    UserEventType,
)


fake = Faker()


class DemoDataGenerator:
    """Generates realistic demo events."""
    
    def __init__(self, source: str = "demo-generator"):
        self.source = source
        self.producer: EventProducer | None = None
        
        # Track generated users for realistic event sequences
        self.users: list[dict[str, Any]] = []
        self.sessions: list[dict[str, Any]] = []
        self.orders: list[dict[str, Any]] = []
    
    async def start(self) -> None:
        """Initialize the producer."""
        self.producer = EventProducer(source=self.source)
        await self.producer.start()
    
    async def stop(self) -> None:
        """Stop the producer."""
        if self.producer:
            await self.producer.stop()
    
    # ========================================================================
    # User Events
    # ========================================================================
    
    def _create_user(self) -> dict[str, Any]:
        """Generate a fake user."""
        user = {
            "user_id": f"usr_{uuid4().hex[:12]}",
            "email": fake.email(),
            "username": fake.user_name(),
            "first_name": fake.first_name(),
            "last_name": fake.last_name(),
            "created_at": datetime.utcnow().isoformat(),
        }
        self.users.append(user)
        return user
    
    async def emit_user_created(self) -> str:
        """Emit a user created event."""
        user = self._create_user()
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=UserEventType.USER_CREATED.value,
                priority=EventPriority.NORMAL,
                partition_key=user["user_id"],
            ),
            data=user,
        )
        
        return await self.producer.publish("events:user", event)
    
    async def emit_user_login(self, user: dict[str, Any] | None = None) -> str:
        """Emit a user login event."""
        if not user:
            user = random.choice(self.users) if self.users else self._create_user()
        
        session = {
            "session_id": f"sess_{uuid4().hex[:12]}",
            "user_id": user["user_id"],
            "started_at": datetime.utcnow().isoformat(),
        }
        self.sessions.append(session)
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=UserEventType.USER_LOGIN.value,
                priority=EventPriority.NORMAL,
                partition_key=user["user_id"],
            ),
            data={
                "user_id": user["user_id"],
                "email": user["email"],
                "ip_address": fake.ipv4(),
                "user_agent": fake.user_agent(),
                "login_method": random.choice(["password", "oauth", "sso"]),
                "mfa_used": random.choice([True, False]),
                "session_id": session["session_id"],
            },
        )
        
        return await self.producer.publish("events:user", event)
    
    # ========================================================================
    # System Events
    # ========================================================================
    
    async def emit_health_check(self) -> str:
        """Emit a system health check event."""
        services = ["api-server", "worker", "scheduler", "database", "cache"]
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=SystemEventType.SYSTEM_HEALTH_CHECK.value,
                priority=EventPriority.LOW,
            ),
            data={
                "service_name": random.choice(services),
                "status": random.choice(["healthy", "healthy", "healthy", "degraded"]),
                "uptime_seconds": random.uniform(3600, 86400 * 7),
                "memory_usage_mb": random.uniform(256, 2048),
                "cpu_usage_percent": random.uniform(5, 80),
                "active_connections": random.randint(10, 500),
                "checks": {
                    "database": True,
                    "redis": True,
                    "external_api": random.choice([True, True, False]),
                },
            },
        )
        
        return await self.producer.publish("events:system", event)
    
    async def emit_system_error(self) -> str:
        """Emit a system error event."""
        error_types = [
            ("ConnectionError", "Failed to connect to external service"),
            ("TimeoutError", "Request timed out after 30 seconds"),
            ("ValidationError", "Invalid input data received"),
            ("DatabaseError", "Query execution failed"),
        ]
        
        error_type, message = random.choice(error_types)
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=SystemEventType.SYSTEM_ERROR.value,
                priority=EventPriority.HIGH,
            ),
            data={
                "service_name": random.choice(["api", "worker", "scheduler"]),
                "error_type": error_type,
                "error_message": message,
                "severity": random.choice(["warning", "error", "critical"]),
                "affected_component": random.choice(["auth", "payments", "notifications"]),
                "context": {
                    "request_id": str(uuid4()),
                    "user_id": self.users[0]["user_id"] if self.users else None,
                },
            },
        )
        
        return await self.producer.publish("events:system", event)
    
    # ========================================================================
    # Business Events
    # ========================================================================
    
    async def emit_order_created(self) -> str:
        """Emit an order created event."""
        user = random.choice(self.users) if self.users else self._create_user()
        
        items = [
            {
                "product_id": f"prod_{uuid4().hex[:8]}",
                "name": fake.catch_phrase(),
                "quantity": random.randint(1, 5),
                "price": round(random.uniform(9.99, 299.99), 2),
            }
            for _ in range(random.randint(1, 4))
        ]
        
        total = sum(item["price"] * item["quantity"] for item in items)
        
        order = {
            "order_id": f"ord_{uuid4().hex[:12]}",
            "user_id": user["user_id"],
            "items": items,
            "total_amount": round(total, 2),
            "currency": "USD",
            "created_at": datetime.utcnow().isoformat(),
        }
        self.orders.append(order)
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=BusinessEventType.ORDER_CREATED.value,
                priority=EventPriority.NORMAL,
                partition_key=order["order_id"],
            ),
            data=order,
        )
        
        return await self.producer.publish("events:business", event)
    
    async def emit_payment_completed(self) -> str:
        """Emit a payment completed event."""
        order = random.choice(self.orders) if self.orders else None
        
        if not order:
            await self.emit_order_created()
            order = self.orders[-1]
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=BusinessEventType.PAYMENT_COMPLETED.value,
                priority=EventPriority.HIGH,
                partition_key=order["order_id"],
            ),
            data={
                "payment_id": f"pay_{uuid4().hex[:12]}",
                "order_id": order["order_id"],
                "user_id": order["user_id"],
                "amount": order["total_amount"],
                "currency": "USD",
                "payment_method": random.choice(["card", "paypal", "apple_pay"]),
                "status": "completed",
                "provider": random.choice(["stripe", "paypal", "braintree"]),
                "transaction_id": f"txn_{uuid4().hex[:16]}",
            },
        )
        
        return await self.producer.publish("events:business", event)
    
    # ========================================================================
    # Analytics Events
    # ========================================================================
    
    async def emit_page_view(self) -> str:
        """Emit a page view analytics event."""
        session = random.choice(self.sessions) if self.sessions else None
        user = random.choice(self.users) if self.users else None
        
        pages = [
            ("/", "Home"),
            ("/products", "Products"),
            ("/products/123", "Product Details"),
            ("/cart", "Shopping Cart"),
            ("/checkout", "Checkout"),
            ("/account", "My Account"),
            ("/about", "About Us"),
        ]
        
        page_url, page_title = random.choice(pages)
        
        event = RawEvent(
            metadata=EventMetadata(
                source=self.source,
                type=AnalyticsEventType.PAGE_VIEW.value,
                priority=EventPriority.LOW,
                partition_key=session["session_id"] if session else None,
            ),
            data={
                "session_id": session["session_id"] if session else f"anon_{uuid4().hex[:8]}",
                "user_id": user["user_id"] if user else None,
                "page_url": page_url,
                "page_title": page_title,
                "referrer": random.choice([None, "https://google.com", "https://facebook.com"]),
                "duration_ms": random.randint(1000, 120000),
                "device_type": random.choice(["desktop", "mobile", "tablet"]),
                "browser": random.choice(["Chrome", "Firefox", "Safari", "Edge"]),
                "os": random.choice(["Windows", "macOS", "iOS", "Android", "Linux"]),
            },
        )
        
        return await self.producer.publish("events:analytics", event)
    
    # ========================================================================
    # Batch Generation
    # ========================================================================
    
    async def generate_realistic_sequence(self, count: int = 100) -> dict[str, int]:
        """
        Generate a realistic sequence of events.
        
        Simulates real user behavior with appropriate event distributions.
        """
        stats = {
            "user_created": 0,
            "user_login": 0,
            "health_check": 0,
            "system_error": 0,
            "order_created": 0,
            "payment_completed": 0,
            "page_view": 0,
        }
        
        # First, create some users
        for _ in range(min(10, count // 10)):
            await self.emit_user_created()
            stats["user_created"] += 1
        
        # Generate mixed events
        for i in range(count - stats["user_created"]):
            # Weight events by typical frequency
            event_type = random.choices(
                ["page_view", "user_login", "health_check", "order_created", 
                 "payment_completed", "system_error", "user_created"],
                weights=[40, 20, 15, 10, 8, 5, 2],
            )[0]
            
            if event_type == "user_created":
                await self.emit_user_created()
            elif event_type == "user_login":
                await self.emit_user_login()
            elif event_type == "health_check":
                await self.emit_health_check()
            elif event_type == "system_error":
                await self.emit_system_error()
            elif event_type == "order_created":
                await self.emit_order_created()
            elif event_type == "payment_completed":
                await self.emit_payment_completed()
            elif event_type == "page_view":
                await self.emit_page_view()
            
            stats[event_type] += 1
            
            # Small delay to simulate realistic timing
            if i % 10 == 0:
                await asyncio.sleep(0.01)
        
        return stats


async def main():
    """Generate demo data."""
    generator = DemoDataGenerator()
    await generator.start()
    
    print("Generating 500 demo events...")
    stats = await generator.generate_realistic_sequence(500)
    
    print("\nGenerated events:")
    for event_type, count in stats.items():
        print(f"  {event_type}: {count}")
    
    await generator.stop()
    print("\nDone!")


if __name__ == "__main__":
    asyncio.run(main())
