"""
EventFlow API Dependencies

FastAPI dependencies for request handling.
"""

from datetime import datetime
from typing import Annotated, AsyncGenerator
from uuid import uuid4

from fastapi import Depends, Header, HTTPException, Request, status
from sqlalchemy.ext.asyncio import AsyncSession
import structlog

from eventflow.config import settings
from eventflow.core import EventProducer, get_broker, RedisStreamBroker
from eventflow.persistence.database import get_session

logger = structlog.get_logger()

# Track startup time for health checks
_startup_time = datetime.utcnow()


def get_startup_time() -> datetime:
    """Get application startup time."""
    return _startup_time


# ============================================================================
# Database Dependency
# ============================================================================

async def get_db() -> AsyncGenerator[AsyncSession, None]:
    """Get database session."""
    async for session in get_session():
        yield session


DatabaseSession = Annotated[AsyncSession, Depends(get_db)]


# ============================================================================
# Broker Dependency
# ============================================================================

async def get_message_broker() -> RedisStreamBroker:
    """Get message broker instance."""
    return await get_broker()


MessageBroker = Annotated[RedisStreamBroker, Depends(get_message_broker)]


# ============================================================================
# Producer Dependency
# ============================================================================

_producer: EventProducer | None = None


async def get_producer() -> EventProducer:
    """Get or create the global event producer."""
    global _producer
    if _producer is None:
        _producer = EventProducer(source="eventflow-api")
        await _producer.start()
    return _producer


async def close_producer() -> None:
    """Close the global producer."""
    global _producer
    if _producer is not None:
        await _producer.stop()
        _producer = None


Producer = Annotated[EventProducer, Depends(get_producer)]


# ============================================================================
# Request ID Dependency
# ============================================================================

async def get_request_id(
    request: Request,
    x_request_id: str | None = Header(default=None, alias="X-Request-ID"),
) -> str:
    """Get or generate request ID for tracing."""
    request_id = x_request_id or str(uuid4())
    # Store in request state for access elsewhere
    request.state.request_id = request_id
    return request_id


RequestId = Annotated[str, Depends(get_request_id)]


# ============================================================================
# API Key Authentication (Optional)
# ============================================================================

async def verify_api_key(
    api_key: str | None = Header(default=None, alias="X-API-Key"),
) -> str | None:
    """
    Verify API key if authentication is enabled.
    
    In production, implement proper API key validation.
    This is a placeholder for demonstration.
    """
    # Skip auth in development mode
    if settings.is_development:
        return api_key
    
    if not api_key:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="API key required",
        )
    
    # TODO: Implement actual API key validation
    # For demo, accept any non-empty key
    return api_key


ApiKey = Annotated[str | None, Depends(verify_api_key)]


# ============================================================================
# Rate Limiting (Simple Implementation)
# ============================================================================

class RateLimiter:
    """
    Simple in-memory rate limiter.
    
    For production, use Redis-based distributed rate limiting.
    """
    
    def __init__(self):
        self._requests: dict[str, list[datetime]] = {}
    
    def _cleanup(self, key: str, window_seconds: int) -> None:
        """Remove old requests outside the window."""
        if key not in self._requests:
            return
        
        cutoff = datetime.utcnow().timestamp() - window_seconds
        self._requests[key] = [
            ts for ts in self._requests[key]
            if ts.timestamp() > cutoff
        ]
    
    def is_allowed(
        self,
        key: str,
        max_requests: int,
        window_seconds: int,
    ) -> bool:
        """Check if request is allowed under rate limit."""
        self._cleanup(key, window_seconds)
        
        if key not in self._requests:
            self._requests[key] = []
        
        if len(self._requests[key]) >= max_requests:
            return False
        
        self._requests[key].append(datetime.utcnow())
        return True


_rate_limiter = RateLimiter()


async def check_rate_limit(
    request: Request,
    api_key: ApiKey,
) -> None:
    """
    Check rate limit for the request.
    
    Rate limiting is based on API key or client IP.
    """
    # Get identifier for rate limiting
    key = api_key or request.client.host if request.client else "unknown"
    
    if not _rate_limiter.is_allowed(
        key,
        settings.rate_limit_requests,
        settings.rate_limit_window_seconds,
    ):
        logger.warning("Rate limit exceeded", key=key)
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded",
        )


RateLimit = Annotated[None, Depends(check_rate_limit)]


# ============================================================================
# Pagination Helper
# ============================================================================

class PaginationParams:
    """Common pagination parameters."""
    
    def __init__(
        self,
        limit: int = 100,
        offset: int = 0,
    ):
        self.limit = min(limit, 1000)  # Cap at 1000
        self.offset = max(offset, 0)


Pagination = Annotated[PaginationParams, Depends()]
