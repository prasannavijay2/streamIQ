"""Pydantic schemas package."""

from backend.app.schemas.error import ErrorDetail, ErrorResponse
from backend.app.schemas.feedback import (
    BatchItemResult,
    FeedbackBatchRequest,
    FeedbackBatchResponse,
    FeedbackCreateRequest,
    FeedbackPublishResponse,
    FeedbackSource,
)
from backend.app.schemas.kafka import (
    KafkaHealthResponse,
    KafkaMetricsResponse,
    KafkaPartitionInfo,
    KafkaTopicInfo,
    KafkaTopicResponse,
)

__all__ = [
    "BatchItemResult",
    "ErrorDetail",
    "ErrorResponse",
    "FeedbackBatchRequest",
    "FeedbackBatchResponse",
    "FeedbackCreateRequest",
    "FeedbackPublishResponse",
    "FeedbackSource",
    "KafkaHealthResponse",
    "KafkaMetricsResponse",
    "KafkaPartitionInfo",
    "KafkaTopicInfo",
    "KafkaTopicResponse",
]
