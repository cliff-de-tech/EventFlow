"""
EventFlow Health & Status API Router

Endpoints for health checks, readiness probes, and system status.
"""

from datetime import datetime
from typing import Any

from fastapi import APIRouter, status
import structlog

from eventflow.api.dependencies import (
    DatabaseSession,
    MessageBroker,
    get_startup_time,
)
from eventflow.api.schemas import HealthResponse, ReadinessResponse
from eventflow.config import settings

logger = structlog.get_logger()

router = APIRouter(tags=["Health"])


@router.get(
    "/health",
    response_model=HealthResponse,
    summary="Health check",
    description="Basic health check for load balancers and monitoring.",
)
async def health_check() -> HealthResponse:
    """
    Basic health check endpoint.
    
    Returns immediately with basic status info.
    Used by load balancers for routing decisions.
    """
    startup_time = get_startup_time()
    uptime = (datetime.utcnow() - startup_time).total_seconds()
    
    return HealthResponse(
        status="healthy",
        version=settings.app_version,
        uptime_seconds=uptime,
        checks={},
    )


@router.get(
    "/health/ready",
    response_model=ReadinessResponse,
    summary="Readiness check",
    description="Deep health check that verifies all dependencies.",
)
async def readiness_check(
    db: DatabaseSession,
    broker: MessageBroker,
) -> ReadinessResponse:
    """
    Readiness check that verifies all dependencies.
    
    Checks:
    - Database connectivity
    - Message broker connectivity
    
    Used by Kubernetes for readiness probes.
    """
    checks = {
        "database": False,
        "broker": False,
    }
    details: dict[str, Any] = {}
    
    # Check database
    try:
        await db.execute("SELECT 1")
        checks["database"] = True
    except Exception as e:
        details["database_error"] = str(e)
        logger.warning("Database health check failed", error=str(e))
    
    # Check broker
    try:
        await broker.client.ping()
        checks["broker"] = True
    except Exception as e:
        details["broker_error"] = str(e)
        logger.warning("Broker health check failed", error=str(e))
    
    is_ready = all(checks.values())
    
    return ReadinessResponse(
        ready=is_ready,
        database=checks["database"],
        broker=checks["broker"],
        details=details,
    )


@router.get(
    "/health/live",
    status_code=status.HTTP_200_OK,
    summary="Liveness check",
    description="Simple liveness probe for Kubernetes.",
)
async def liveness_check() -> dict[str, str]:
    """
    Simple liveness check.
    
    Returns 200 if the process is alive.
    Used by Kubernetes for liveness probes.
    """
    return {"status": "alive"}


@router.get(
    "/status",
    summary="System status",
    description="Detailed system status and configuration.",
)
async def system_status(
    db: DatabaseSession,
    broker: MessageBroker,
) -> dict[str, Any]:
    """
    Get detailed system status including configuration and statistics.
    """
    startup_time = get_startup_time()
    uptime = (datetime.utcnow() - startup_time).total_seconds()
    
    # Get broker info
    broker_info = {}
    try:
        info = await broker.client.info()
        broker_info = {
            "connected_clients": info.get("connected_clients"),
            "used_memory_human": info.get("used_memory_human"),
            "redis_version": info.get("redis_version"),
        }
    except Exception:
        pass
    
    return {
        "application": {
            "name": settings.app_name,
            "version": settings.app_version,
            "environment": settings.environment,
            "debug": settings.debug,
        },
        "runtime": {
            "uptime_seconds": uptime,
            "startup_time": startup_time.isoformat(),
        },
        "broker": broker_info,
        "configuration": {
            "batch_size": settings.event_batch_size,
            "flush_interval_ms": settings.event_flush_interval_ms,
            "max_retries": settings.max_retries,
            "dlq_enabled": settings.dlq_enabled,
        },
    }
