"""SQLAlchemy ORM model for persisted AI-analyzed customer feedback."""

from datetime import datetime

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    Float,
    Index,
    Integer,
    String,
    Text,
    func,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from backend.app.db.base import Base


class AnalyzedFeedback(Base):
    """Persisted AI-analyzed customer feedback record."""

    __tablename__ = "analyzed_feedback"
    __table_args__ = (
        CheckConstraint("processing_latency_ms >= 0", name="ck_af_latency_nonneg"),
        CheckConstraint("kafka_partition >= 0", name="ck_af_partition_nonneg"),
        CheckConstraint("kafka_offset >= 0", name="ck_af_offset_nonneg"),
        Index("ix_analyzed_feedback_event_timestamp", "event_timestamp"),
        Index("ix_analyzed_feedback_customer_ts", "customer_id", "event_timestamp"),
        Index("ix_analyzed_feedback_sentiment", "sentiment"),
        Index("ix_analyzed_feedback_category", "category"),
        Index("ix_analyzed_feedback_priority", "priority"),
        Index("ix_analyzed_feedback_escalation_ts", "requires_escalation", "event_timestamp"),
    )

    event_id: Mapped[str] = mapped_column(String(128), primary_key=True)
    customer_id: Mapped[str] = mapped_column(String(128), nullable=False)
    feedback: Mapped[str] = mapped_column(Text, nullable=False)
    source: Mapped[str] = mapped_column(String(32), nullable=False)
    event_timestamp: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )

    sentiment: Mapped[str] = mapped_column(String(16), nullable=False)
    category: Mapped[str] = mapped_column(String(32), nullable=False)
    priority: Mapped[str] = mapped_column(String(16), nullable=False)
    emotion: Mapped[str] = mapped_column(String(32), nullable=False)
    summary: Mapped[str] = mapped_column(String(500), nullable=False)
    recommended_action: Mapped[str] = mapped_column(String(500), nullable=False)
    department: Mapped[str] = mapped_column(String(32), nullable=False)
    requires_escalation: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False
    )
    keywords: Mapped[list[str]] = mapped_column(JSONB, nullable=False)

    model_name: Mapped[str] = mapped_column(String(128), nullable=False)
    processing_latency_ms: Mapped[float] = mapped_column(Float, nullable=False)
    input_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    output_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    total_tokens: Mapped[int | None] = mapped_column(Integer, nullable=True)
    prompt_version: Mapped[str] = mapped_column(String(32), nullable=False)
    schema_version: Mapped[str] = mapped_column(String(16), nullable=False)
    analyzed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )

    kafka_topic: Mapped[str] = mapped_column(String(128), nullable=False)
    kafka_partition: Mapped[int] = mapped_column(Integer, nullable=False)
    kafka_offset: Mapped[int] = mapped_column(BigInteger, nullable=False)
