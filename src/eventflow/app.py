"""
EventFlow FastAPI Application

Main application entry point with all routes and middleware.
"""

import time
from contextlib import asynccontextmanager
from typing import AsyncGenerator

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import JSONResponse
import structlog

from eventflow.api import (
    dlq_router,
    events_router,
    health_router,
    metrics_router,
    subscriptions_router,
)
from eventflow.api.dependencies import close_producer
from eventflow.config import settings
from eventflow.core import close_broker
from eventflow.observability import (
    RequestLogger,
    get_metrics,
    get_metrics_content_type,
    record_http_request,
    setup_logging,
)
from eventflow.persistence import close_engine, init_database

logger = structlog.get_logger()


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncGenerator[None, None]:
    """
    Application lifespan manager.
    
    Handles startup and shutdown tasks.
    """
    # Startup
    setup_logging()
    logger.info(
        "Starting EventFlow",
        version=settings.app_version,
        environment=settings.environment,
    )
    
    # Initialize database
    await init_database()
    
    yield
    
    # Shutdown
    logger.info("Shutting down EventFlow")
    await close_producer()
    await close_broker()
    await close_engine()


# Create FastAPI application
app = FastAPI(
    title="EventFlow",
    description="""
    # EventFlow - Event-Driven Backend
    
    A production-grade event streaming platform for real-time visibility 
    into user actions and system events.
    
    ## Features
    
    - **Event Publishing**: High-throughput event ingestion with batching
    - **Event Streaming**: Real-time event delivery to consumers
    - **Event Storage**: Persistent storage for audit and replay
    - **Dead Letter Queue**: Automatic handling of failed events
    - **Subscriptions**: Flexible event filtering and routing
    - **Metrics**: Prometheus-compatible metrics export
    
    ## Event Categories
    
    - `user.*` - User actions (login, signup, activity)
    - `system.*` - System events (errors, health, deployments)
    - `business.*` - Business domain events (orders, payments)
    - `analytics.*` - Analytics and tracking events
    
    ## Architecture
    
    EventFlow uses Redis Streams as the message broker and PostgreSQL
    for persistent storage. Events follow the CloudEvents specification
    for interoperability.
    """,
    version=settings.app_version,
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

# CORS middleware
app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.cors_origins,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


# Request logging middleware
@app.middleware("http")
async def logging_middleware(request: Request, call_next) -> Response:
    """Add request logging and metrics."""
    start_time = time.time()
    
    # Generate or get request ID
    request_id = request.headers.get("X-Request-ID", f"{time.time()}")
    
    # Bind request context
    RequestLogger.bind_request_context(
        request_id=request_id,
        method=request.method,
        path=request.url.path,
        client_ip=request.client.host if request.client else None,
    )
    
    try:
        response = await call_next(request)
        
        # Record metrics
        duration = time.time() - start_time
        record_http_request(
            method=request.method,
            endpoint=request.url.path,
            status_code=response.status_code,
            duration=duration,
        )
        
        # Add request ID to response
        response.headers["X-Request-ID"] = request_id
        
        # Log request completion
        logger.info(
            "Request completed",
            status_code=response.status_code,
            duration_ms=round(duration * 1000, 2),
        )
        
        return response
        
    except Exception as e:
        duration = time.time() - start_time
        logger.error(
            "Request failed",
            error=str(e),
            duration_ms=round(duration * 1000, 2),
        )
        raise
    finally:
        RequestLogger.clear_request_context()


# Exception handlers
@app.exception_handler(Exception)
async def global_exception_handler(request: Request, exc: Exception) -> JSONResponse:
    """Handle uncaught exceptions."""
    logger.error(
        "Unhandled exception",
        error=str(exc),
        path=request.url.path,
        method=request.method,
    )
    
    return JSONResponse(
        status_code=500,
        content={
            "error": "internal_server_error",
            "message": "An unexpected error occurred",
        },
    )


# Include routers
app.include_router(health_router)
app.include_router(events_router, prefix="/api/v1")
app.include_router(dlq_router, prefix="/api/v1")
app.include_router(subscriptions_router, prefix="/api/v1")
app.include_router(metrics_router, prefix="/api/v1")


# Prometheus metrics endpoint
@app.get("/metrics", tags=["Monitoring"])
async def prometheus_metrics() -> Response:
    """Export Prometheus metrics."""
    return Response(
        content=get_metrics(),
        media_type=get_metrics_content_type(),
    )


# Root endpoint
@app.get("/", tags=["Root"])
async def root() -> dict:
    """API root with basic information."""
    return {
        "name": "EventFlow",
        "version": settings.app_version,
        "status": "running",
        "docs": "/docs",
        "health": "/health",
    }
