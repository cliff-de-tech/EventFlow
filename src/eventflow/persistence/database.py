"""
EventFlow Database Connection Management

Provides async database session management using SQLAlchemy.
"""

from contextlib import asynccontextmanager
from typing import AsyncGenerator

from sqlalchemy.ext.asyncio import (
    AsyncEngine,
    AsyncSession,
    async_sessionmaker,
    create_async_engine,
)
import structlog

from eventflow.config import settings

logger = structlog.get_logger()


# Global engine instance
_engine: AsyncEngine | None = None


def get_engine() -> AsyncEngine:
    """
    Get or create the async database engine.
    
    Uses connection pooling for efficient database access.
    """
    global _engine
    
    if _engine is None:
        _engine = create_async_engine(
            str(settings.database_url),
            pool_size=settings.database_pool_size,
            max_overflow=settings.database_pool_overflow,
            pool_pre_ping=True,  # Enable connection health checks
            echo=settings.debug,  # Log SQL in debug mode
        )
        logger.info(
            "Database engine created",
            url=str(settings.database_url).split("@")[-1],  # Hide credentials
            pool_size=settings.database_pool_size,
        )
    
    return _engine


async def close_engine() -> None:
    """Close the database engine and cleanup connections."""
    global _engine
    
    if _engine is not None:
        await _engine.dispose()
        _engine = None
        logger.info("Database engine closed")


# Session factory
def get_session_factory() -> async_sessionmaker[AsyncSession]:
    """Get the async session factory."""
    return async_sessionmaker(
        bind=get_engine(),
        class_=AsyncSession,
        expire_on_commit=False,
        autoflush=False,
    )


# Convenience accessor for session factory
async_session_factory = get_session_factory()


async def get_session() -> AsyncGenerator[AsyncSession, None]:
    """
    Dependency for getting database sessions.
    
    Usage in FastAPI:
        @app.get("/")
        async def endpoint(db: AsyncSession = Depends(get_session)):
            ...
    """
    factory = get_session_factory()
    async with factory() as session:
        try:
            yield session
        except Exception:
            await session.rollback()
            raise
        finally:
            await session.close()


@asynccontextmanager
async def session_scope() -> AsyncGenerator[AsyncSession, None]:
    """
    Context manager for database sessions.
    
    Usage:
        async with session_scope() as session:
            result = await session.execute(query)
    """
    factory = get_session_factory()
    session = factory()
    
    try:
        yield session
        await session.commit()
    except Exception:
        await session.rollback()
        raise
    finally:
        await session.close()


async def init_database() -> None:
    """
    Initialize database tables.
    
    Creates all tables defined in the models if they don't exist.
    """
    from eventflow.models.database import Base
    
    engine = get_engine()
    
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    
    logger.info("Database tables initialized")


async def drop_database() -> None:
    """
    Drop all database tables.
    
    WARNING: This will delete all data!
    """
    from eventflow.models.database import Base
    
    engine = get_engine()
    
    async with engine.begin() as conn:
        await conn.run_sync(Base.metadata.drop_all)
    
    logger.warning("Database tables dropped")


async def check_database_connection() -> bool:
    """
    Check if database is accessible.
    
    Returns:
        True if connection successful, False otherwise.
    """
    try:
        engine = get_engine()
        async with engine.connect() as conn:
            await conn.execute("SELECT 1")
        return True
    except Exception as e:
        logger.error("Database connection check failed", error=str(e))
        return False
