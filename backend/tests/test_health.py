"""Automated tests for StreamIQ root and health endpoints."""

from fastapi.testclient import TestClient

from backend.app.main import app

client = TestClient(app)


def test_read_root() -> None:
    """Verify GET / returns application name and running status."""
    response = client.get("/")
    assert response.status_code == 200
    data = response.json()
    assert data["application"] == "StreamIQ API"
    assert data["version"] == "0.1.0"
    assert data["status"] == "running"


def test_health_check() -> None:
    """Verify GET /health returns healthy status."""
    response = client.get("/health")
    assert response.status_code == 200
    assert response.json() == {"status": "healthy"}


def test_swagger_docs_accessible() -> None:
    """Verify Swagger UI and OpenAPI schema are enabled and accessible."""
    docs_response = client.get("/docs")
    assert docs_response.status_code == 200

    openapi_response = client.get("/openapi.json")
    assert openapi_response.status_code == 200
    assert openapi_response.json()["info"]["title"] == "StreamIQ API"
