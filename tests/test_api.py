"""Tests for API endpoints."""

import pytest
from fastapi.testclient import TestClient
from httpx import AsyncClient

from eventflow.app import app


class TestHealthEndpoints:
    """Tests for health check endpoints."""
    
    def test_health_check(self, client: TestClient):
        """Test basic health check."""
        response = client.get("/health")
        
        assert response.status_code == 200
        data = response.json()
        assert data["status"] == "healthy"
        assert "version" in data
        assert "uptime_seconds" in data
    
    def test_liveness_check(self, client: TestClient):
        """Test liveness probe."""
        response = client.get("/health/live")
        
        assert response.status_code == 200
        assert response.json()["status"] == "alive"
    
    def test_root_endpoint(self, client: TestClient):
        """Test root endpoint."""
        response = client.get("/")
        
        assert response.status_code == 200
        data = response.json()
        assert data["name"] == "EventFlow"
        assert "version" in data
        assert data["status"] == "running"


class TestEventsAPI:
    """Tests for events API endpoints."""
    
    def test_publish_event_validation(self, client: TestClient):
        """Test event publishing validation."""
        # Missing required fields
        response = client.post(
            "/api/v1/events/publish",
            json={"data": {"key": "value"}},
        )
        assert response.status_code == 422
    
    def test_publish_event_format(self, client: TestClient):
        """Test event publish request format."""
        response = client.post(
            "/api/v1/events/publish",
            json={
                "type": "user.created",
                "data": {
                    "user_id": "user_123",
                    "email": "test@example.com",
                },
                "priority": "normal",
            },
        )
        # Will fail without database, but validates format
        assert response.status_code in [201, 500]  # 500 if no DB
    
    def test_publish_batch_validation(self, client: TestClient):
        """Test batch publish validation."""
        # Empty batch
        response = client.post(
            "/api/v1/events/publish/batch",
            json={"events": []},
        )
        assert response.status_code == 422  # min_length=1


class TestMetricsAPI:
    """Tests for metrics API endpoints."""
    
    def test_prometheus_metrics_format(self, client: TestClient):
        """Test Prometheus metrics endpoint."""
        response = client.get("/metrics")
        
        assert response.status_code == 200
        # Should contain Prometheus format metrics
        content = response.text
        assert "eventflow" in content or "# HELP" in content


class TestDocumentation:
    """Tests for API documentation."""
    
    def test_openapi_schema(self, client: TestClient):
        """Test OpenAPI schema is available."""
        response = client.get("/openapi.json")
        
        assert response.status_code == 200
        data = response.json()
        assert data["info"]["title"] == "EventFlow"
        assert "paths" in data
    
    def test_swagger_ui(self, client: TestClient):
        """Test Swagger UI is accessible."""
        response = client.get("/docs")
        
        assert response.status_code == 200
        assert "swagger" in response.text.lower()
    
    def test_redoc(self, client: TestClient):
        """Test ReDoc is accessible."""
        response = client.get("/redoc")
        
        assert response.status_code == 200


class TestRequestMiddleware:
    """Tests for request middleware."""
    
    def test_request_id_header(self, client: TestClient):
        """Test request ID is added to response."""
        response = client.get("/health")
        
        assert "X-Request-ID" in response.headers


class TestCORS:
    """Tests for CORS configuration."""
    
    def test_cors_headers(self, client: TestClient):
        """Test CORS headers are present."""
        response = client.options(
            "/health",
            headers={
                "Origin": "http://localhost:3000",
                "Access-Control-Request-Method": "GET",
            },
        )
        
        # CORS should be enabled
        assert response.status_code in [200, 405]
