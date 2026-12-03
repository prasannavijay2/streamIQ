"""Reusable AI feedback intelligence service shared by FastAPI and Kafka consumers."""

import asyncio
from datetime import datetime, timezone
import logging

from backend.app.core.config import settings
from backend.app.core.exceptions import InvalidInputError
from backend.app.schemas.feedback import FeedbackCreateRequest
from backend.app.services.groq_service import GroqService
from streaming.prompts import PROMPT_VERSION, SYSTEM_PROMPT, build_user_prompt
from streaming.schemas import AnalyzedFeedbackEvent, FeedbackEvent

logger = logging.getLogger(__name__)


class AIService:
    """Orchestrates prompt construction, Groq inference, and metadata enrichment."""

    def __init__(self, groq_service: GroqService) -> None:
        self._groq = groq_service

    async def analyze_event(
        self,
        event: FeedbackEvent,
        stop_event: asyncio.Event | None = None,
    ) -> AnalyzedFeedbackEvent:
        """Analyze a validated FeedbackEvent and return an AnalyzedFeedbackEvent."""
        # Send only feedback text and source channel; omit customer_id and timestamps.
        user_prompt = build_user_prompt(feedback=event.feedback, source=event.source)
        inference = await self._groq.analyze_feedback(
            system_prompt=SYSTEM_PROMPT,
            user_prompt=user_prompt,
            stop_event=stop_event,
        )
        return AnalyzedFeedbackEvent(
            event_id=event.event_id,
            customer_id=event.customer_id,
            feedback=event.feedback,
            source=event.source,
            event_timestamp=event.timestamp,
            analysis=inference.analysis,
            analysis_timestamp=datetime.now(timezone.utc),
            model_name=inference.model_name,
            processing_latency_ms=inference.latency_ms,
            prompt_version=PROMPT_VERSION,
            input_tokens=inference.input_tokens,
            output_tokens=inference.output_tokens,
            total_tokens=inference.total_tokens,
        )

    async def analyze_request(
        self,
        request: FeedbackCreateRequest,
        request_id: str = "unknown",
    ) -> AnalyzedFeedbackEvent:
        """Convert a FeedbackCreateRequest into a FeedbackEvent and analyze it."""
        event = FeedbackEvent(
            customer_id=request.customer_id,
            feedback=request.feedback,
            source=request.source,
        )
        analyzed = await self.analyze_event(event)
        logger.info(
            "request_id=%s event_id=%s model=%s sentiment=%s priority=%s latency_ms=%.2f",
            request_id,
            analyzed.event_id,
            analyzed.model_name,
            analyzed.analysis.sentiment,
            analyzed.analysis.priority,
            analyzed.processing_latency_ms,
        )
        return analyzed

    async def analyze_batch(
        self,
        requests: list[FeedbackCreateRequest],
        request_id: str = "unknown",
    ) -> list[AnalyzedFeedbackEvent | Exception]:
        """Analyze a bounded batch of feedback requests concurrently."""
        if len(requests) > settings.GROQ_MAX_BATCH_SIZE:
            raise InvalidInputError(
                f"AI batch size {len(requests)} exceeds maximum of {settings.GROQ_MAX_BATCH_SIZE}."
            )

        events = [
            FeedbackEvent(
                customer_id=req.customer_id,
                feedback=req.feedback,
                source=req.source,
            )
            for req in requests
        ]
        results = await asyncio.gather(
            *(self.analyze_event(event) for event in events),
            return_exceptions=True,
        )
        logger.info(
            "request_id=%s ai_batch_total=%d succeeded=%d failed=%d",
            request_id,
            len(results),
            sum(1 for r in results if not isinstance(r, Exception)),
            sum(1 for r in results if isinstance(r, Exception)),
        )
        return results
