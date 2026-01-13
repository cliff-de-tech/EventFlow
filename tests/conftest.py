"""
Pytest configuration and fixtures for EventFlow tests.
"""

import asyncio
from datetime import datetime
from typing import AsyncGenerator, Generator
from uuid import uuid4

import pytest
import pytest_asyncio
from fastapi.testclient import TestClient
from httpx import AsyncClient
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine, async_sessionmaker
from sqlalchemy.pool import NullPool

from eventflow.app import app
from eventflow.config import settings
from eventflow.models.database import Base
from eventflow.schemas import EventMetadata, EventPriority, RawEvent


# Use SQLite for testing
TEST_DATABASE_URL = "sqlite+aiosqlite:///:memory:"


@pytest.fixture(scope="session")
def event_loop() -> Generator[asyncio.AbstractEventLoop, None, None]:
    """Create event loop for the test session."""
    loop = asyncio.get_event_loop_policy().new_event_loop()
    yield loop
    loop.close()


@pytest_asyncio.fixture(scope="function")
async def db_engine():
    """Create test database engine."""
    engine = create_async_engine(
        TEST_DATABASE_URL,
        poolclass=NullPool,
        echo=False,
    )
    
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    
    yield engine
    
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    
    await engine.dispose()


@pytest_asyncio.fixture(scope="function")
async def db_session(db_engine) -> AsyncGenerator[AsyncSession, None]:
    """Create test database session."""
    session_factory = async_sessionmaker(
        bind=db_engine,
        class_=AsyncSession,
        expire_on_commit=False,
    )
    
    async with session_factory() as session:
        yield session


@pytest.fixture
def client() -> Generator[TestClient, None, None]:
    """Create test client for synchronous tests."""
    with TestClient(app) as c:
        yield c


@pytest_asyncio.fixture
async def async_client() -> AsyncGenerator[AsyncClient, None]:
    """Create async test client."""
    async with AsyncClient(app=app, base_url="http://test") as ac:
        yield ac


@pytest.fixture
def sample_event() -> RawEvent:
    """Create a sample event for testing."""
    return RawEvent(
        metadata=EventMetadata(
            id=uuid4(),
            source="test-service",
            type="user.created",
            priority=EventPriority.NORMAL,
            time=datetime.utcnow(),
        ),
        data={
            "user_id": "user_123",
            "email": "test@example.com",
            "username": "testuser",
        },
    )


@pytest.fixture
def sample_events() -> list[RawEvent]:
    """Create multiple sample events for testing."""
    events = []
    event_types = [
        "user.created",
        "user.login",
        "user.updated",
        "system.health_check",
        "business.order.created",
    ]
    
    for i, event_type in enumerate(event_types):
        events.append(
            RawEvent(
                metadata=EventMetadata(
                    id=uuid4(),
                    source="test-service",
                    type=event_type,
                    priority=EventPriority.NORMAL,
                    time=datetime.utcnow(),
                ),
                data={
                    "index": i,
                    "test_id": f"test_{i}",
                },
            )
        )
    
    return events


class MockBroker:
    """Mock message broker for testing."""
    
    def __init__(self):
        self._messages: dict[str, list[RawEvent]] = {}
        self._connected = False
    
    async def connect(self) -> None:
        self._connected = True
    
    async def disconnect(self) -> None:
        self._connected = False
    
    async def publish(self, topic: str, event: RawEvent) -> str:
        if topic not in self._messages:
            self._messages[topic] = []
        self._messages[topic].append(event)
        return f"msg_{len(self._messages[topic])}"
    
    async def publish_batch(self, topic: str, events: list[RawEvent]) -> list[str]:
        return [await self.publish(topic, e) for e in events]
    
    def get_messages(self, topic: str) -> list[RawEvent]:
        return self._messages.get(topic, [])
    
    def clear(self) -> None:
        self._messages.clear()


@pytest.fixture
def mock_broker() -> MockBroker:
    """Create mock broker for testing."""
    return MockBroker()
