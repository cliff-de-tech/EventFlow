"""
EventFlow Schemas Package

Provides type-safe event schemas and data models.
"""

from eventflow.schemas.events import (
    AnalyticsEventType,
    BusinessEventType,
    ClickPayload,
    Event,
    EventCategory,
    EventFactory,
    EventMetadata,
    EventPriority,
    EventStatus,
    OrderCreatedPayload,
    PageViewPayload,
    PaymentPayload,
    RawEvent,
    SystemErrorPayload,
    SystemEventType,
    SystemHealthPayload,
    UserActivityPayload,
    UserCreatedPayload,
    UserEventType,
    UserLoginPayload,
)

__all__ = [
    # Enums
    "EventPriority",
    "EventStatus",
    "EventCategory",
    "UserEventType",
    "SystemEventType",
    "BusinessEventType",
    "AnalyticsEventType",
    # Core Models
    "Event",
    "RawEvent",
    "EventMetadata",
    "EventFactory",
    # Payloads
    "UserCreatedPayload",
    "UserLoginPayload",
    "UserActivityPayload",
    "SystemHealthPayload",
    "SystemErrorPayload",
    "OrderCreatedPayload",
    "PaymentPayload",
    "PageViewPayload",
    "ClickPayload",
]
