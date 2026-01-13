"""
EventFlow Persistence Package

Database and storage utilities.
"""

from eventflow.persistence.database import (
    async_session_factory,
    check_database_connection,
    close_engine,
    get_engine,
    get_session,
    get_session_factory,
    init_database,
    session_scope,
)
from eventflow.persistence.repository import (
    ConsumerOffsetRepository,
    DLQRepository,
    EventRepository,
    SubscriptionRepository,
)

__all__ = [
    # Database
    "get_engine",
    "close_engine",
    "get_session",
    "get_session_factory",
    "async_session_factory",
    "session_scope",
    "init_database",
    "check_database_connection",
    # Repositories
    "EventRepository",
    "DLQRepository",
    "ConsumerOffsetRepository",
    "SubscriptionRepository",
]
