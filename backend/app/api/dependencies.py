"""FastAPI dependency injection providers."""

from typing import Annotated

from fastapi import Depends, Request, WebSocket

from backend.app.db.repository import FeedbackRepository
from backend.app.services.ai_service import AIService
from backend.app.services.analytics_service import AnalyticsService
from backend.app.services.feedback_service import FeedbackService
from backend.app.services.groq_service import GroqService
from backend.app.services.kafka_service import KafkaService
from backend.app.services.live_stream_service import LiveStreamService


def get_feedback_repository() -> FeedbackRepository:
    """Return a FeedbackRepository instance."""
    return FeedbackRepository()


def get_analytics_service(
    repository: Annotated[FeedbackRepository, Depends(get_feedback_repository)],
) -> AnalyticsService:
    """Return an AnalyticsService bound to FeedbackRepository."""
    return AnalyticsService(repository=repository)


def get_live_stream_service(
    request: Request = None,
    websocket: WebSocket = None,
) -> LiveStreamService:
    """Retrieve the process-wide LiveStreamService from HTTP or WebSocket state."""
    conn = request or websocket
    return conn.app.state.live_stream_service


def get_kafka_service(request: Request) -> KafkaService:
    """Retrieve the process-wide KafkaService from application state."""
    return request.app.state.kafka_service


def get_feedback_service(
    kafka_service: Annotated[KafkaService, Depends(get_kafka_service)],
) -> FeedbackService:
    """Build a FeedbackService bound to the active KafkaService."""
    return FeedbackService(kafka_service=kafka_service)


def get_groq_service(request: Request) -> GroqService:
    """Retrieve the process-wide GroqService from application state."""
    return request.app.state.groq_service


def get_ai_service(request: Request) -> AIService:
    """Retrieve the process-wide AIService from application state."""
    return request.app.state.ai_service
