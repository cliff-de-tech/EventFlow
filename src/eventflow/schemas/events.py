"""
EventFlow Event Schemas

Defines the canonical event schema used throughout the system.
All events follow CloudEvents specification for interoperability.

Event Categories:
    - user.*: User action events (login, signup, activity)
    - system.*: System events (health, errors, deployments)
    - business.*: Business domain events (orders, payments)
    - analytics.*: Analytics and tracking events
"""

from datetime import datetime
from enum import Enum
from typing import Any, Generic, TypeVar
from uuid import UUID, uuid4

from pydantic import BaseModel, ConfigDict, Field


# ============================================================================
# Event Enums
# ============================================================================

class EventPriority(str, Enum):
    """Event processing priority levels."""
    LOW = "low"
    NORMAL = "normal"
    HIGH = "high"
    CRITICAL = "critical"


class EventStatus(str, Enum):
    """Event processing status."""
    PENDING = "pending"
    PROCESSING = "processing"
    COMPLETED = "completed"
    FAILED = "failed"
    DEAD_LETTERED = "dead_lettered"


class EventCategory(str, Enum):
    """High-level event categories."""
    USER = "user"
    SYSTEM = "system"
    BUSINESS = "business"
    ANALYTICS = "analytics"


# ============================================================================
# Event Types by Category
# ============================================================================

class UserEventType(str, Enum):
    """User-related event types."""
    USER_CREATED = "user.created"
    USER_UPDATED = "user.updated"
    USER_DELETED = "user.deleted"
    USER_LOGIN = "user.login"
    USER_LOGOUT = "user.logout"
    USER_PASSWORD_RESET = "user.password_reset"
    USER_EMAIL_VERIFIED = "user.email_verified"
    USER_PROFILE_VIEWED = "user.profile_viewed"


class SystemEventType(str, Enum):
    """System-related event types."""
    SYSTEM_STARTUP = "system.startup"
    SYSTEM_SHUTDOWN = "system.shutdown"
    SYSTEM_HEALTH_CHECK = "system.health_check"
    SYSTEM_ERROR = "system.error"
    SYSTEM_WARNING = "system.warning"
    SYSTEM_DEPLOYMENT = "system.deployment"
    SYSTEM_CONFIG_CHANGE = "system.config_change"


class BusinessEventType(str, Enum):
    """Business domain event types."""
    ORDER_CREATED = "business.order.created"
    ORDER_UPDATED = "business.order.updated"
    ORDER_CANCELLED = "business.order.cancelled"
    ORDER_COMPLETED = "business.order.completed"
    PAYMENT_INITIATED = "business.payment.initiated"
    PAYMENT_COMPLETED = "business.payment.completed"
    PAYMENT_FAILED = "business.payment.failed"
    INVENTORY_UPDATED = "business.inventory.updated"


class AnalyticsEventType(str, Enum):
    """Analytics and tracking event types."""
    PAGE_VIEW = "analytics.page_view"
    CLICK = "analytics.click"
    SEARCH = "analytics.search"
    CONVERSION = "analytics.conversion"
    SESSION_START = "analytics.session_start"
    SESSION_END = "analytics.session_end"
    FEATURE_USED = "analytics.feature_used"


# ============================================================================
# Base Event Schema (CloudEvents Compliant)
# ============================================================================

T = TypeVar("T", bound=BaseModel)


class EventMetadata(BaseModel):
    """
    Event metadata following CloudEvents specification.
    
    See: https://cloudevents.io/
    """
    model_config = ConfigDict(frozen=True)
    
    # Required CloudEvents attributes
    id: UUID = Field(default_factory=uuid4, description="Unique event identifier")
    source: str = Field(description="URI identifying the event producer")
    specversion: str = Field(default="1.0", description="CloudEvents spec version")
    type: str = Field(description="Event type (e.g., user.created)")
    
    # Optional CloudEvents attributes
    datacontenttype: str = Field(default="application/json", description="Content type of data")
    dataschema: str | None = Field(default=None, description="URI to data schema")
    subject: str | None = Field(default=None, description="Subject of the event")
    time: datetime = Field(default_factory=datetime.utcnow, description="Event timestamp")
    
    # EventFlow extensions
    priority: EventPriority = Field(default=EventPriority.NORMAL)
    correlation_id: UUID | None = Field(default=None, description="Correlation ID for tracing")
    causation_id: UUID | None = Field(default=None, description="ID of causing event")
    partition_key: str | None = Field(default=None, description="Key for partitioning")
    
    # Processing metadata
    retry_count: int = Field(default=0, ge=0)
    max_retries: int = Field(default=3, ge=0)
    ttl_seconds: int | None = Field(default=None, description="Time to live")


class Event(BaseModel, Generic[T]):
    """
    Base event model with typed payload.
    
    Example:
        event = Event[UserCreatedPayload](
            metadata=EventMetadata(source="user-service", type="user.created"),
            data=UserCreatedPayload(user_id="123", email="user@example.com")
        )
    """
    model_config = ConfigDict(
        json_schema_extra={
            "example": {
                "metadata": {
                    "id": "550e8400-e29b-41d4-a716-446655440000",
                    "source": "eventflow/user-service",
                    "type": "user.created",
                    "time": "2024-01-15T10:30:00Z",
                    "priority": "normal"
                },
                "data": {
                    "user_id": "user_123",
                    "email": "user@example.com"
                }
            }
        }
    )
    
    metadata: EventMetadata
    data: T


class RawEvent(BaseModel):
    """
    Raw event model for untyped event handling.
    Used by consumers that need to process events dynamically.
    """
    metadata: EventMetadata
    data: dict[str, Any]


# ============================================================================
# Event Payloads by Category
# ============================================================================

# User Event Payloads
class UserCreatedPayload(BaseModel):
    """Payload for user creation events."""
    user_id: str = Field(description="Unique user identifier")
    email: str = Field(description="User email address")
    username: str | None = Field(default=None)
    created_at: datetime = Field(default_factory=datetime.utcnow)
    metadata: dict[str, Any] = Field(default_factory=dict)


class UserLoginPayload(BaseModel):
    """Payload for user login events."""
    user_id: str
    email: str
    ip_address: str | None = None
    user_agent: str | None = None
    login_method: str = "password"  # password, oauth, sso
    mfa_used: bool = False
    session_id: str | None = None


class UserActivityPayload(BaseModel):
    """Payload for user activity events."""
    user_id: str
    action: str
    resource_type: str | None = None
    resource_id: str | None = None
    details: dict[str, Any] = Field(default_factory=dict)


# System Event Payloads
class SystemHealthPayload(BaseModel):
    """Payload for system health check events."""
    service_name: str
    status: str  # healthy, degraded, unhealthy
    uptime_seconds: float
    memory_usage_mb: float | None = None
    cpu_usage_percent: float | None = None
    active_connections: int | None = None
    checks: dict[str, bool] = Field(default_factory=dict)


class SystemErrorPayload(BaseModel):
    """Payload for system error events."""
    service_name: str
    error_type: str
    error_message: str
    stack_trace: str | None = None
    severity: str = "error"  # warning, error, critical
    affected_component: str | None = None
    context: dict[str, Any] = Field(default_factory=dict)


# Business Event Payloads
class OrderCreatedPayload(BaseModel):
    """Payload for order creation events."""
    order_id: str
    user_id: str
    items: list[dict[str, Any]]
    total_amount: float
    currency: str = "USD"
    shipping_address: dict[str, Any] | None = None
    billing_address: dict[str, Any] | None = None


class PaymentPayload(BaseModel):
    """Payload for payment events."""
    payment_id: str
    order_id: str
    user_id: str
    amount: float
    currency: str = "USD"
    payment_method: str  # card, paypal, bank_transfer
    status: str  # initiated, completed, failed, refunded
    provider: str | None = None
    transaction_id: str | None = None


# Analytics Event Payloads
class PageViewPayload(BaseModel):
    """Payload for page view analytics events."""
    session_id: str
    user_id: str | None = None
    page_url: str
    page_title: str | None = None
    referrer: str | None = None
    duration_ms: int | None = None
    device_type: str | None = None  # desktop, mobile, tablet
    browser: str | None = None
    os: str | None = None


class ClickPayload(BaseModel):
    """Payload for click analytics events."""
    session_id: str
    user_id: str | None = None
    element_id: str | None = None
    element_class: str | None = None
    element_text: str | None = None
    page_url: str
    x_position: int | None = None
    y_position: int | None = None


# ============================================================================
# Event Factory
# ============================================================================

class EventFactory:
    """
    Factory for creating properly structured events.
    
    Example:
        factory = EventFactory(source="user-service")
        event = factory.create_user_event(
            event_type=UserEventType.USER_CREATED,
            payload=UserCreatedPayload(user_id="123", email="test@test.com")
        )
    """
    
    def __init__(self, source: str, default_priority: EventPriority = EventPriority.NORMAL):
        self.source = source
        self.default_priority = default_priority
    
    def create_event(
        self,
        event_type: str,
        data: BaseModel,
        priority: EventPriority | None = None,
        correlation_id: UUID | None = None,
        partition_key: str | None = None,
    ) -> RawEvent:
        """Create a raw event with the given parameters."""
        metadata = EventMetadata(
            source=self.source,
            type=event_type,
            priority=priority or self.default_priority,
            correlation_id=correlation_id,
            partition_key=partition_key,
        )
        return RawEvent(metadata=metadata, data=data.model_dump())
    
    def create_user_event(
        self,
        event_type: UserEventType,
        payload: BaseModel,
        user_id: str | None = None,
        **kwargs: Any,
    ) -> RawEvent:
        """Create a user-related event."""
        return self.create_event(
            event_type=event_type.value,
            data=payload,
            partition_key=user_id,
            **kwargs,
        )
    
    def create_system_event(
        self,
        event_type: SystemEventType,
        payload: BaseModel,
        **kwargs: Any,
    ) -> RawEvent:
        """Create a system-related event."""
        return self.create_event(
            event_type=event_type.value,
            data=payload,
            priority=EventPriority.HIGH if "error" in event_type.value else EventPriority.NORMAL,
            **kwargs,
        )
    
    def create_business_event(
        self,
        event_type: BusinessEventType,
        payload: BaseModel,
        order_id: str | None = None,
        **kwargs: Any,
    ) -> RawEvent:
        """Create a business domain event."""
        return self.create_event(
            event_type=event_type.value,
            data=payload,
            partition_key=order_id,
            **kwargs,
        )
    
    def create_analytics_event(
        self,
        event_type: AnalyticsEventType,
        payload: BaseModel,
        session_id: str | None = None,
        **kwargs: Any,
    ) -> RawEvent:
        """Create an analytics event."""
        return self.create_event(
            event_type=event_type.value,
            data=payload,
            partition_key=session_id,
            priority=EventPriority.LOW,
            **kwargs,
        )
