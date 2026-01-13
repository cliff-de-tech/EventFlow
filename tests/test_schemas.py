"""Tests for event schemas."""

from datetime import datetime
from uuid import UUID, uuid4

import pytest

from eventflow.schemas import (
    AnalyticsEventType,
    BusinessEventType,
    Event,
    EventFactory,
    EventMetadata,
    EventPriority,
    EventStatus,
    PageViewPayload,
    RawEvent,
    SystemEventType,
    SystemHealthPayload,
    UserCreatedPayload,
    UserEventType,
)


class TestEventMetadata:
    """Tests for EventMetadata model."""
    
    def test_default_values(self):
        """Test default values are set correctly."""
        metadata = EventMetadata(
            source="test-source",
            type="test.event",
        )
        
        assert isinstance(metadata.id, UUID)
        assert metadata.specversion == "1.0"
        assert metadata.datacontenttype == "application/json"
        assert metadata.priority == EventPriority.NORMAL
        assert metadata.retry_count == 0
        assert metadata.max_retries == 3
        assert isinstance(metadata.time, datetime)
    
    def test_custom_values(self):
        """Test custom values are set correctly."""
        event_id = uuid4()
        correlation_id = uuid4()
        
        metadata = EventMetadata(
            id=event_id,
            source="custom-source",
            type="custom.event",
            priority=EventPriority.HIGH,
            correlation_id=correlation_id,
            partition_key="partition-1",
        )
        
        assert metadata.id == event_id
        assert metadata.source == "custom-source"
        assert metadata.type == "custom.event"
        assert metadata.priority == EventPriority.HIGH
        assert metadata.correlation_id == correlation_id
        assert metadata.partition_key == "partition-1"
    
    def test_frozen_model(self):
        """Test that metadata is immutable."""
        metadata = EventMetadata(
            source="test",
            type="test.event",
        )
        
        with pytest.raises(Exception):  # ValidationError for frozen model
            metadata.source = "modified"


class TestRawEvent:
    """Tests for RawEvent model."""
    
    def test_create_raw_event(self):
        """Test creating a raw event."""
        metadata = EventMetadata(
            source="test-source",
            type="user.created",
        )
        data = {"user_id": "123", "email": "test@test.com"}
        
        event = RawEvent(metadata=metadata, data=data)
        
        assert event.metadata.source == "test-source"
        assert event.metadata.type == "user.created"
        assert event.data["user_id"] == "123"
        assert event.data["email"] == "test@test.com"
    
    def test_json_serialization(self):
        """Test JSON serialization."""
        metadata = EventMetadata(
            source="test-source",
            type="user.created",
        )
        event = RawEvent(metadata=metadata, data={"key": "value"})
        
        json_str = event.model_dump_json()
        assert "test-source" in json_str
        assert "user.created" in json_str
        assert '"key":"value"' in json_str or '"key": "value"' in json_str


class TestEventPayloads:
    """Tests for event payload models."""
    
    def test_user_created_payload(self):
        """Test UserCreatedPayload."""
        payload = UserCreatedPayload(
            user_id="user_123",
            email="test@example.com",
            username="testuser",
        )
        
        assert payload.user_id == "user_123"
        assert payload.email == "test@example.com"
        assert payload.username == "testuser"
        assert isinstance(payload.created_at, datetime)
    
    def test_system_health_payload(self):
        """Test SystemHealthPayload."""
        payload = SystemHealthPayload(
            service_name="api-server",
            status="healthy",
            uptime_seconds=3600.5,
            memory_usage_mb=512.3,
            cpu_usage_percent=25.5,
        )
        
        assert payload.service_name == "api-server"
        assert payload.status == "healthy"
        assert payload.uptime_seconds == 3600.5
    
    def test_page_view_payload(self):
        """Test PageViewPayload."""
        payload = PageViewPayload(
            session_id="session_123",
            user_id="user_456",
            page_url="/dashboard",
            page_title="Dashboard",
            device_type="desktop",
        )
        
        assert payload.session_id == "session_123"
        assert payload.page_url == "/dashboard"


class TestEventFactory:
    """Tests for EventFactory."""
    
    def test_create_user_event(self):
        """Test creating user events."""
        factory = EventFactory(source="user-service")
        payload = UserCreatedPayload(
            user_id="user_123",
            email="test@example.com",
        )
        
        event = factory.create_user_event(
            event_type=UserEventType.USER_CREATED,
            payload=payload,
            user_id="user_123",
        )
        
        assert event.metadata.source == "user-service"
        assert event.metadata.type == "user.created"
        assert event.metadata.partition_key == "user_123"
        assert event.data["user_id"] == "user_123"
    
    def test_create_system_event(self):
        """Test creating system events."""
        factory = EventFactory(source="system-monitor")
        payload = SystemHealthPayload(
            service_name="api",
            status="healthy",
            uptime_seconds=3600,
        )
        
        event = factory.create_system_event(
            event_type=SystemEventType.SYSTEM_HEALTH_CHECK,
            payload=payload,
        )
        
        assert event.metadata.source == "system-monitor"
        assert event.metadata.type == "system.health_check"
    
    def test_create_analytics_event(self):
        """Test creating analytics events with low priority."""
        factory = EventFactory(source="analytics-sdk")
        payload = PageViewPayload(
            session_id="sess_123",
            page_url="/home",
        )
        
        event = factory.create_analytics_event(
            event_type=AnalyticsEventType.PAGE_VIEW,
            payload=payload,
            session_id="sess_123",
        )
        
        assert event.metadata.priority == EventPriority.LOW
        assert event.metadata.partition_key == "sess_123"


class TestEventEnums:
    """Tests for event enumerations."""
    
    def test_event_priority_values(self):
        """Test priority enum values."""
        assert EventPriority.LOW.value == "low"
        assert EventPriority.NORMAL.value == "normal"
        assert EventPriority.HIGH.value == "high"
        assert EventPriority.CRITICAL.value == "critical"
    
    def test_event_status_values(self):
        """Test status enum values."""
        assert EventStatus.PENDING.value == "pending"
        assert EventStatus.PROCESSING.value == "processing"
        assert EventStatus.COMPLETED.value == "completed"
        assert EventStatus.FAILED.value == "failed"
        assert EventStatus.DEAD_LETTERED.value == "dead_lettered"
    
    def test_user_event_types(self):
        """Test user event type values."""
        assert UserEventType.USER_CREATED.value == "user.created"
        assert UserEventType.USER_LOGIN.value == "user.login"
        assert UserEventType.USER_UPDATED.value == "user.updated"
