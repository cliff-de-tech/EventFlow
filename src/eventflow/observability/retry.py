"""
EventFlow Retry Mechanism

Provides robust retry logic with exponential backoff and circuit breakers.
"""

import asyncio
from datetime import datetime, timedelta
from functools import wraps
from typing import Any, Callable, TypeVar

from tenacity import (
    AsyncRetrying,
    RetryError,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)
import structlog

from eventflow.config import settings

logger = structlog.get_logger()


T = TypeVar("T")


class RetryConfig:
    """Configuration for retry behavior."""
    
    def __init__(
        self,
        max_attempts: int = 3,
        base_delay_ms: int = 1000,
        max_delay_ms: int = 60000,
        exponential_base: float = 2.0,
        retry_exceptions: tuple[type[Exception], ...] = (Exception,),
    ):
        self.max_attempts = max_attempts
        self.base_delay_ms = base_delay_ms
        self.max_delay_ms = max_delay_ms
        self.exponential_base = exponential_base
        self.retry_exceptions = retry_exceptions


# Default retry config from settings
DEFAULT_RETRY_CONFIG = RetryConfig(
    max_attempts=settings.max_retries,
    base_delay_ms=settings.retry_delay_base_ms,
    max_delay_ms=settings.retry_delay_max_ms,
)


def calculate_backoff_delay(
    attempt: int,
    base_delay_ms: int,
    max_delay_ms: int,
    exponential_base: float = 2.0,
) -> int:
    """
    Calculate exponential backoff delay.
    
    Args:
        attempt: Current attempt number (1-based)
        base_delay_ms: Base delay in milliseconds
        max_delay_ms: Maximum delay in milliseconds
        exponential_base: Base for exponential calculation
    
    Returns:
        Delay in milliseconds
    """
    delay = base_delay_ms * (exponential_base ** (attempt - 1))
    return min(int(delay), max_delay_ms)


async def retry_async(
    func: Callable[..., Any],
    *args: Any,
    config: RetryConfig | None = None,
    on_retry: Callable[[int, Exception], None] | None = None,
    **kwargs: Any,
) -> Any:
    """
    Execute a function with retry logic.
    
    Args:
        func: Async function to execute
        args: Positional arguments for the function
        config: Retry configuration
        on_retry: Callback called on each retry with (attempt, exception)
        kwargs: Keyword arguments for the function
    
    Returns:
        Function result
    
    Raises:
        The last exception if all retries fail
    """
    cfg = config or DEFAULT_RETRY_CONFIG
    last_exception: Exception | None = None
    
    for attempt in range(1, cfg.max_attempts + 1):
        try:
            return await func(*args, **kwargs)
        except cfg.retry_exceptions as e:
            last_exception = e
            
            if attempt < cfg.max_attempts:
                delay_ms = calculate_backoff_delay(
                    attempt,
                    cfg.base_delay_ms,
                    cfg.max_delay_ms,
                    cfg.exponential_base,
                )
                
                logger.warning(
                    "Retrying after failure",
                    func=func.__name__,
                    attempt=attempt,
                    max_attempts=cfg.max_attempts,
                    delay_ms=delay_ms,
                    error=str(e),
                )
                
                if on_retry:
                    on_retry(attempt, e)
                
                await asyncio.sleep(delay_ms / 1000.0)
            else:
                logger.error(
                    "All retry attempts exhausted",
                    func=func.__name__,
                    attempts=cfg.max_attempts,
                    error=str(e),
                )
    
    if last_exception:
        raise last_exception
    raise RuntimeError("Unexpected retry state")


def with_retry(
    config: RetryConfig | None = None,
    on_retry: Callable[[int, Exception], None] | None = None,
):
    """
    Decorator to add retry logic to async functions.
    
    Example:
        @with_retry(RetryConfig(max_attempts=5))
        async def call_external_service():
            ...
    """
    def decorator(func: Callable[..., T]) -> Callable[..., T]:
        @wraps(func)
        async def wrapper(*args: Any, **kwargs: Any) -> T:
            return await retry_async(
                func,
                *args,
                config=config,
                on_retry=on_retry,
                **kwargs,
            )
        return wrapper
    return decorator


class CircuitBreaker:
    """
    Circuit breaker pattern implementation.
    
    Prevents cascading failures by stopping requests to a failing service.
    
    States:
    - CLOSED: Normal operation, requests pass through
    - OPEN: Service is failing, requests are rejected
    - HALF_OPEN: Testing if service has recovered
    """
    
    CLOSED = "closed"
    OPEN = "open"
    HALF_OPEN = "half_open"
    
    def __init__(
        self,
        name: str,
        failure_threshold: int = 5,
        recovery_timeout_seconds: int = 30,
        half_open_max_calls: int = 3,
    ):
        """
        Initialize circuit breaker.
        
        Args:
            name: Circuit breaker name for identification
            failure_threshold: Failures before opening circuit
            recovery_timeout_seconds: Time before attempting recovery
            half_open_max_calls: Max calls in half-open state
        """
        self.name = name
        self.failure_threshold = failure_threshold
        self.recovery_timeout = timedelta(seconds=recovery_timeout_seconds)
        self.half_open_max_calls = half_open_max_calls
        
        self._state = self.CLOSED
        self._failure_count = 0
        self._success_count = 0
        self._last_failure_time: datetime | None = None
        self._half_open_calls = 0
    
    @property
    def state(self) -> str:
        """Get current circuit state."""
        self._check_state_transition()
        return self._state
    
    @property
    def is_closed(self) -> bool:
        """Check if circuit is closed (normal operation)."""
        return self.state == self.CLOSED
    
    @property
    def is_open(self) -> bool:
        """Check if circuit is open (blocking requests)."""
        return self.state == self.OPEN
    
    def _check_state_transition(self) -> None:
        """Check if state should transition."""
        if self._state == self.OPEN and self._last_failure_time:
            if datetime.utcnow() - self._last_failure_time > self.recovery_timeout:
                self._transition_to_half_open()
    
    def _transition_to_half_open(self) -> None:
        """Transition to half-open state."""
        self._state = self.HALF_OPEN
        self._half_open_calls = 0
        logger.info("Circuit breaker half-open", name=self.name)
    
    def record_success(self) -> None:
        """Record a successful call."""
        if self._state == self.HALF_OPEN:
            self._success_count += 1
            self._half_open_calls += 1
            
            if self._success_count >= self.half_open_max_calls:
                self._state = self.CLOSED
                self._failure_count = 0
                self._success_count = 0
                logger.info("Circuit breaker closed", name=self.name)
        elif self._state == self.CLOSED:
            self._failure_count = max(0, self._failure_count - 1)
    
    def record_failure(self) -> None:
        """Record a failed call."""
        self._failure_count += 1
        self._last_failure_time = datetime.utcnow()
        
        if self._state == self.HALF_OPEN:
            self._state = self.OPEN
            logger.warning("Circuit breaker re-opened", name=self.name)
        elif self._failure_count >= self.failure_threshold:
            self._state = self.OPEN
            logger.warning(
                "Circuit breaker opened",
                name=self.name,
                failures=self._failure_count,
            )
    
    def allow_request(self) -> bool:
        """Check if a request should be allowed."""
        state = self.state
        
        if state == self.CLOSED:
            return True
        elif state == self.HALF_OPEN:
            return self._half_open_calls < self.half_open_max_calls
        else:  # OPEN
            return False
    
    async def execute(
        self,
        func: Callable[..., Any],
        *args: Any,
        **kwargs: Any,
    ) -> Any:
        """
        Execute a function through the circuit breaker.
        
        Raises:
            CircuitBreakerOpenError: If circuit is open
        """
        if not self.allow_request():
            raise CircuitBreakerOpenError(
                f"Circuit breaker '{self.name}' is open"
            )
        
        try:
            result = await func(*args, **kwargs)
            self.record_success()
            return result
        except Exception as e:
            self.record_failure()
            raise
    
    def get_stats(self) -> dict[str, Any]:
        """Get circuit breaker statistics."""
        return {
            "name": self.name,
            "state": self.state,
            "failure_count": self._failure_count,
            "failure_threshold": self.failure_threshold,
            "last_failure": self._last_failure_time.isoformat() if self._last_failure_time else None,
        }


class CircuitBreakerOpenError(Exception):
    """Raised when attempting to call through an open circuit breaker."""
    pass


# Global circuit breakers registry
_circuit_breakers: dict[str, CircuitBreaker] = {}


def get_circuit_breaker(
    name: str,
    failure_threshold: int = 5,
    recovery_timeout_seconds: int = 30,
) -> CircuitBreaker:
    """
    Get or create a circuit breaker by name.
    
    Args:
        name: Circuit breaker identifier
        failure_threshold: Failures before opening
        recovery_timeout_seconds: Recovery timeout
    
    Returns:
        CircuitBreaker instance
    """
    if name not in _circuit_breakers:
        _circuit_breakers[name] = CircuitBreaker(
            name=name,
            failure_threshold=failure_threshold,
            recovery_timeout_seconds=recovery_timeout_seconds,
        )
    return _circuit_breakers[name]
