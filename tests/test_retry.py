"""Tests for retry and circuit breaker functionality."""

import asyncio
from datetime import datetime

import pytest

from eventflow.observability.retry import (
    CircuitBreaker,
    CircuitBreakerOpenError,
    RetryConfig,
    calculate_backoff_delay,
    retry_async,
    with_retry,
)


class TestBackoffCalculation:
    """Tests for backoff delay calculation."""
    
    def test_first_attempt(self):
        """Test delay for first attempt."""
        delay = calculate_backoff_delay(
            attempt=1,
            base_delay_ms=1000,
            max_delay_ms=60000,
        )
        assert delay == 1000
    
    def test_exponential_increase(self):
        """Test exponential backoff increase."""
        delays = [
            calculate_backoff_delay(i, 1000, 60000)
            for i in range(1, 5)
        ]
        
        # Should be exponentially increasing
        assert delays[0] < delays[1] < delays[2] < delays[3]
        
        # Should follow 2^n pattern
        assert delays[0] == 1000   # 1000 * 2^0
        assert delays[1] == 2000   # 1000 * 2^1
        assert delays[2] == 4000   # 1000 * 2^2
        assert delays[3] == 8000   # 1000 * 2^3
    
    def test_max_delay_cap(self):
        """Test that delay is capped at maximum."""
        delay = calculate_backoff_delay(
            attempt=10,
            base_delay_ms=1000,
            max_delay_ms=5000,
        )
        assert delay == 5000


class TestRetryAsync:
    """Tests for async retry function."""
    
    @pytest.mark.asyncio
    async def test_successful_first_attempt(self):
        """Test successful execution on first attempt."""
        call_count = 0
        
        async def successful_func():
            nonlocal call_count
            call_count += 1
            return "success"
        
        result = await retry_async(
            successful_func,
            config=RetryConfig(max_attempts=3),
        )
        
        assert result == "success"
        assert call_count == 1
    
    @pytest.mark.asyncio
    async def test_retry_on_failure(self):
        """Test retry on failure."""
        call_count = 0
        
        async def failing_then_success():
            nonlocal call_count
            call_count += 1
            if call_count < 3:
                raise ValueError("Temporary failure")
            return "success"
        
        result = await retry_async(
            failing_then_success,
            config=RetryConfig(max_attempts=5, base_delay_ms=1),
        )
        
        assert result == "success"
        assert call_count == 3
    
    @pytest.mark.asyncio
    async def test_max_retries_exceeded(self):
        """Test exception raised when max retries exceeded."""
        async def always_fails():
            raise ValueError("Always fails")
        
        with pytest.raises(ValueError, match="Always fails"):
            await retry_async(
                always_fails,
                config=RetryConfig(max_attempts=3, base_delay_ms=1),
            )
    
    @pytest.mark.asyncio
    async def test_on_retry_callback(self):
        """Test on_retry callback is called."""
        retry_attempts = []
        
        async def failing_func():
            if len(retry_attempts) < 2:
                raise ValueError("Fail")
            return "success"
        
        def on_retry(attempt: int, exc: Exception):
            retry_attempts.append(attempt)
        
        await retry_async(
            failing_func,
            config=RetryConfig(max_attempts=5, base_delay_ms=1),
            on_retry=on_retry,
        )
        
        assert len(retry_attempts) == 2
        assert retry_attempts == [1, 2]


class TestWithRetryDecorator:
    """Tests for @with_retry decorator."""
    
    @pytest.mark.asyncio
    async def test_decorator_success(self):
        """Test decorator with successful function."""
        @with_retry(RetryConfig(max_attempts=3))
        async def decorated_func():
            return "decorated_success"
        
        result = await decorated_func()
        assert result == "decorated_success"
    
    @pytest.mark.asyncio
    async def test_decorator_with_retries(self):
        """Test decorator with retries."""
        attempts = 0
        
        @with_retry(RetryConfig(max_attempts=5, base_delay_ms=1))
        async def retrying_func():
            nonlocal attempts
            attempts += 1
            if attempts < 3:
                raise ValueError("Not yet")
            return "finally"
        
        result = await retrying_func()
        assert result == "finally"
        assert attempts == 3


class TestCircuitBreaker:
    """Tests for circuit breaker pattern."""
    
    def test_initial_state_closed(self):
        """Test circuit starts closed."""
        cb = CircuitBreaker("test")
        assert cb.state == CircuitBreaker.CLOSED
        assert cb.is_closed
    
    def test_opens_after_threshold(self):
        """Test circuit opens after failure threshold."""
        cb = CircuitBreaker("test", failure_threshold=3)
        
        # Record failures
        cb.record_failure()
        cb.record_failure()
        assert cb.is_closed
        
        cb.record_failure()  # Third failure
        assert cb.is_open
    
    def test_success_resets_count(self):
        """Test success decrements failure count."""
        cb = CircuitBreaker("test", failure_threshold=3)
        
        cb.record_failure()
        cb.record_failure()
        cb.record_success()
        cb.record_success()
        cb.record_failure()
        
        # Should still be closed
        assert cb.is_closed
    
    def test_allow_request_when_closed(self):
        """Test requests allowed when closed."""
        cb = CircuitBreaker("test")
        assert cb.allow_request()
    
    def test_reject_request_when_open(self):
        """Test requests rejected when open."""
        cb = CircuitBreaker("test", failure_threshold=1)
        cb.record_failure()
        
        assert cb.is_open
        assert not cb.allow_request()
    
    @pytest.mark.asyncio
    async def test_execute_through_circuit(self):
        """Test executing function through circuit breaker."""
        cb = CircuitBreaker("test")
        
        async def success_func():
            return "success"
        
        result = await cb.execute(success_func)
        assert result == "success"
    
    @pytest.mark.asyncio
    async def test_execute_raises_when_open(self):
        """Test execute raises error when circuit is open."""
        cb = CircuitBreaker("test", failure_threshold=1)
        cb.record_failure()
        
        async def some_func():
            return "result"
        
        with pytest.raises(CircuitBreakerOpenError):
            await cb.execute(some_func)
    
    def test_get_stats(self):
        """Test circuit breaker statistics."""
        cb = CircuitBreaker("test-circuit", failure_threshold=5)
        cb.record_failure()
        cb.record_failure()
        
        stats = cb.get_stats()
        
        assert stats["name"] == "test-circuit"
        assert stats["state"] == "closed"
        assert stats["failure_count"] == 2
        assert stats["failure_threshold"] == 5
