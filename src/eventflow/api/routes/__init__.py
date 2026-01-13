"""
EventFlow API Routes Package
"""

from eventflow.api.routes.dlq import router as dlq_router
from eventflow.api.routes.events import router as events_router
from eventflow.api.routes.health import router as health_router
from eventflow.api.routes.metrics import router as metrics_router
from eventflow.api.routes.subscriptions import router as subscriptions_router

__all__ = [
    "events_router",
    "health_router",
    "dlq_router",
    "subscriptions_router",
    "metrics_router",
]
