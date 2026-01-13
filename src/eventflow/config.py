"""
EventFlow Configuration Management

Centralized configuration using pydantic-settings for type-safe,
environment-driven configuration with validation.
"""

from functools import lru_cache
from typing import Literal

from pydantic import Field, PostgresDsn, RedisDsn, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    """
    Application settings loaded from environment variables.
    
    All settings can be overridden via environment variables prefixed with EVENTFLOW_.
    Example: EVENTFLOW_DEBUG=true, EVENTFLOW_DATABASE_URL=postgresql://...
    """
    
    model_config = SettingsConfigDict(
        env_prefix="EVENTFLOW_",
        env_file=".env",
        env_file_encoding="utf-8",
        case_sensitive=False,
        extra="ignore",
    )
    
    # Application Settings
    app_name: str = "EventFlow"
    app_version: str = "1.0.0"
    debug: bool = False
    environment: Literal["development", "staging", "production"] = "development"
    
    # Server Settings
    host: str = "0.0.0.0"
    port: int = 8000
    workers: int = Field(default=4, ge=1, le=32)
    
    # Database Settings
    database_url: PostgresDsn = Field(
        default="postgresql+asyncpg://eventflow:eventflow@localhost:5432/eventflow"
    )
    database_pool_size: int = Field(default=20, ge=5, le=100)
    database_pool_overflow: int = Field(default=10, ge=0, le=50)
    
    # Redis Settings (Message Broker)
    redis_url: RedisDsn = Field(default="redis://localhost:6379/0")
    redis_max_connections: int = Field(default=50, ge=10, le=200)
    
    # Event Processing Settings
    event_batch_size: int = Field(default=100, ge=1, le=1000)
    event_flush_interval_ms: int = Field(default=1000, ge=100, le=10000)
    consumer_prefetch_count: int = Field(default=10, ge=1, le=100)
    
    # Retry Settings
    max_retries: int = Field(default=3, ge=1, le=10)
    retry_delay_base_ms: int = Field(default=1000, ge=100, le=10000)
    retry_delay_max_ms: int = Field(default=60000, ge=1000, le=300000)
    
    # Dead Letter Queue Settings
    dlq_enabled: bool = True
    dlq_retention_days: int = Field(default=7, ge=1, le=30)
    
    # Monitoring Settings
    metrics_enabled: bool = True
    metrics_port: int = Field(default=9090, ge=1024, le=65535)
    tracing_enabled: bool = True
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_format: Literal["json", "console"] = "json"
    
    # Security Settings
    api_key_header: str = "X-API-Key"
    cors_origins: list[str] = ["*"]
    rate_limit_requests: int = Field(default=1000, ge=10, le=10000)
    rate_limit_window_seconds: int = Field(default=60, ge=1, le=3600)
    
    @field_validator("database_url", mode="before")
    @classmethod
    def validate_database_url(cls, v: str) -> str:
        """Ensure database URL uses asyncpg driver."""
        if isinstance(v, str) and "postgresql://" in v and "+asyncpg" not in v:
            return v.replace("postgresql://", "postgresql+asyncpg://")
        return v
    
    @property
    def is_production(self) -> bool:
        """Check if running in production environment."""
        return self.environment == "production"
    
    @property
    def is_development(self) -> bool:
        """Check if running in development environment."""
        return self.environment == "development"


@lru_cache
def get_settings() -> Settings:
    """
    Get cached application settings.
    
    Returns:
        Settings instance loaded from environment variables.
    """
    return Settings()


# Export settings instance for convenience
settings = get_settings()
