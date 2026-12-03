"""Feedback business service converting requests into Kafka events."""

import asyncio
import logging

from backend.app.core.config import settings
from backend.app.core.exceptions import InvalidInputError, KafkaDeliveryTimeoutError
from backend.app.schemas.feedback import (
    BatchItemResult,
    FeedbackBatchRequest,
    FeedbackBatchResponse,
    FeedbackCreateRequest,
    FeedbackPublishResponse,
)
from backend.app.services.kafka_service import KafkaService
from streaming.schemas import FeedbackEvent

logger = logging.getLogger(__name__)


class FeedbackService:
    """Validates feedback requests and publishes them via KafkaService."""

    def __init__(self, kafka_service: KafkaService) -> None:
        self._kafka = kafka_service

    @staticmethod
    def _to_feedback_event(request: FeedbackCreateRequest) -> FeedbackEvent:
        return FeedbackEvent(
            customer_id=request.customer_id,
            feedback=request.feedback,
            source=request.source,
        )

    async def publish_single(
        self,
        request: FeedbackCreateRequest,
        request_id: str = "unknown",
    ) -> FeedbackPublishResponse:
        """Publish a single feedback event and return broker-confirmed metadata."""
        event = self._to_feedback_event(request)
        confirmation = await self._kafka.publish_event(event, request_id=request_id)
        logger.info(
            "request_id=%s event_id=%s delivery=confirmed topic=%s partition=%d offset=%d",
            request_id,
            event.event_id,
            confirmation.topic,
            confirmation.partition,
            confirmation.offset,
        )
        return FeedbackPublishResponse(
            event_id=event.event_id,
            customer_id=event.customer_id,
            source=request.source,
            timestamp=event.timestamp,
            topic=confirmation.topic,
            partition=confirmation.partition,
            offset=confirmation.offset,
        )

    async def publish_batch(
        self,
        request: FeedbackBatchRequest,
        request_id: str = "unknown",
    ) -> FeedbackBatchResponse:
        """Publish a batch of feedback events independently (non-atomic)."""
        if len(request.events) > settings.MAX_FEEDBACK_BATCH_SIZE:
            raise InvalidInputError(
                f"Batch size {len(request.events)} exceeds maximum of {settings.MAX_FEEDBACK_BATCH_SIZE}."
            )

        events = [self._to_feedback_event(item) for item in request.events]
        outcomes = await asyncio.gather(
            *(self._kafka.publish_event(event, request_id=request_id) for event in events),
            return_exceptions=True,
        )

        results: list[BatchItemResult] = []
        delivered_count = 0
        failed_count = 0
        unknown_count = 0

        for idx, (event, outcome) in enumerate(zip(events, outcomes)):
            if isinstance(outcome, KafkaDeliveryTimeoutError):
                unknown_count += 1
                results.append(
                    BatchItemResult(
                        index=idx,
                        event_id=event.event_id,
                        customer_id=event.customer_id,
                        outcome="unknown",
                        error=outcome.message,
                    )
                )
            elif isinstance(outcome, Exception):
                failed_count += 1
                results.append(
                    BatchItemResult(
                        index=idx,
                        event_id=event.event_id,
                        customer_id=event.customer_id,
                        outcome="failed",
                        error=str(outcome),
                    )
                )
            else:
                delivered_count += 1
                results.append(
                    BatchItemResult(
                        index=idx,
                        event_id=event.event_id,
                        customer_id=event.customer_id,
                        outcome="delivered",
                        topic=outcome.topic,
                        partition=outcome.partition,
                        offset=outcome.offset,
                    )
                )

        logger.info(
            "request_id=%s batch_total=%d delivered=%d failed=%d unknown=%d",
            request_id,
            len(events),
            delivered_count,
            failed_count,
            unknown_count,
        )
        return FeedbackBatchResponse(
            total=len(events),
            delivered_count=delivered_count,
            failed_count=failed_count,
            unknown_count=unknown_count,
            atomic=False,
            results=results,
        )
