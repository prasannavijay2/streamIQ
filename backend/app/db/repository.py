"""Repository layer for idempotent persistence and querying of AnalyzedFeedback."""

from datetime import datetime
import logging
from typing import Any

from sqlalchemy import Select, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.metrics import DB_INSERTS_TOTAL
from backend.app.models.analyzed_feedback import AnalyzedFeedback
from streaming.schemas import AnalyzedFeedbackEvent

logger = logging.getLogger(__name__)

SORTABLE_COLUMNS: dict[str, Any] = {
    "event_timestamp": AnalyzedFeedback.event_timestamp,
    "analyzed_at": AnalyzedFeedback.analyzed_at,
    "created_at": AnalyzedFeedback.created_at,
    "priority": AnalyzedFeedback.priority,
    "sentiment": AnalyzedFeedback.sentiment,
    "processing_latency_ms": AnalyzedFeedback.processing_latency_ms,
}


def map_event_to_row_values(
    event: AnalyzedFeedbackEvent,
    *,
    kafka_topic: str,
    kafka_partition: int,
    kafka_offset: int,
) -> dict[str, Any]:
    """Map an AnalyzedFeedbackEvent schema to an analyzed_feedback row dictionary."""
    return {
        "event_id": event.event_id,
        "customer_id": event.customer_id,
        "feedback": event.feedback,
        "source": event.source,
        "event_timestamp": event.event_timestamp,
        "sentiment": event.analysis.sentiment,
        "category": event.analysis.category,
        "priority": event.analysis.priority,
        "emotion": event.analysis.emotion,
        "summary": event.analysis.summary,
        "recommended_action": event.analysis.recommended_action,
        "department": event.analysis.department,
        "requires_escalation": event.analysis.requires_escalation,
        "keywords": list(event.analysis.keywords),
        "model_name": event.model_name,
        "processing_latency_ms": event.processing_latency_ms,
        "input_tokens": event.input_tokens,
        "output_tokens": event.output_tokens,
        "total_tokens": event.total_tokens,
        "prompt_version": event.prompt_version,
        "schema_version": event.schema_version,
        "analyzed_at": event.analysis_timestamp,
        "kafka_topic": kafka_topic,
        "kafka_partition": kafka_partition,
        "kafka_offset": kafka_offset,
    }


def _escape_like(value: str) -> str:
    return value.replace("\\", "\\\\").replace("%", "\\%").replace("_", "\\_")


class FeedbackRepository:
    """Data-access repository for analyzed customer feedback."""

    async def insert_analyzed_feedback(
        self,
        session: AsyncSession,
        event: AnalyzedFeedbackEvent,
        *,
        kafka_topic: str,
        kafka_partition: int,
        kafka_offset: int,
    ) -> bool:
        """Idempotently insert an AnalyzedFeedbackEvent (first-write-wins).

        Returns True if a new row was inserted, or False if event_id already existed.
        """
        values = map_event_to_row_values(
            event,
            kafka_topic=kafka_topic,
            kafka_partition=kafka_partition,
            kafka_offset=kafka_offset,
        )
        stmt = (
            pg_insert(AnalyzedFeedback)
            .values(**values)
            .on_conflict_do_nothing(index_elements=[AnalyzedFeedback.event_id])
            .returning(AnalyzedFeedback.event_id)
        )
        result = await session.execute(stmt)
        inserted_id = result.scalar_one_or_none()
        if inserted_id is not None:
            DB_INSERTS_TOTAL.labels(outcome="inserted").inc()
            return True

        # Duplicate event_id: check for material payload conflict without overwriting.
        existing = await session.execute(
            select(
                AnalyzedFeedback.customer_id,
                AnalyzedFeedback.feedback,
                AnalyzedFeedback.source,
            ).where(AnalyzedFeedback.event_id == event.event_id)
        )
        row = existing.first()
        if row is not None and (
            row.customer_id != event.customer_id
            or row.feedback != event.feedback
            or row.source != event.source
        ):
            DB_INSERTS_TOTAL.labels(outcome="conflict").inc()
            logger.warning(
                "Duplicate event_id=%s detected with conflicting original fields; "
                "preserving existing first-write-wins record.",
                event.event_id,
            )
        else:
            DB_INSERTS_TOTAL.labels(outcome="duplicate").inc()
        return False

    async def get_by_event_id(
        self,
        session: AsyncSession,
        event_id: str,
    ) -> AnalyzedFeedback | None:
        """Retrieve a single stored feedback record by event_id."""
        stmt = select(AnalyzedFeedback).where(AnalyzedFeedback.event_id == event_id)
        result = await session.execute(stmt)
        return result.scalar_one_or_none()

    @staticmethod
    def _apply_filters(
        stmt: Select[Any],
        *,
        sentiment: str | None = None,
        category: str | None = None,
        priority: str | None = None,
        department: str | None = None,
        customer_id: str | None = None,
        requires_escalation: bool | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        search: str | None = None,
    ) -> Select[Any]:
        if sentiment is not None:
            stmt = stmt.where(AnalyzedFeedback.sentiment == sentiment)
        if category is not None:
            stmt = stmt.where(AnalyzedFeedback.category == category)
        if priority is not None:
            stmt = stmt.where(AnalyzedFeedback.priority == priority)
        if department is not None:
            stmt = stmt.where(AnalyzedFeedback.department == department)
        if customer_id is not None:
            stmt = stmt.where(AnalyzedFeedback.customer_id == customer_id)
        if requires_escalation is not None:
            stmt = stmt.where(AnalyzedFeedback.requires_escalation == requires_escalation)
        if start_date is not None:
            stmt = stmt.where(AnalyzedFeedback.event_timestamp >= start_date)
        if end_date is not None:
            stmt = stmt.where(AnalyzedFeedback.event_timestamp <= end_date)
        if search is not None and search.strip():
            pattern = f"%{_escape_like(search.strip())}%"
            stmt = stmt.where(
                or_(
                    AnalyzedFeedback.feedback.ilike(pattern, escape="\\"),
                    AnalyzedFeedback.summary.ilike(pattern, escape="\\"),
                )
            )
        return stmt

    async def list_feedback(
        self,
        session: AsyncSession,
        *,
        page: int = 1,
        page_size: int = 20,
        sentiment: str | None = None,
        category: str | None = None,
        priority: str | None = None,
        department: str | None = None,
        customer_id: str | None = None,
        requires_escalation: bool | None = None,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
        search: str | None = None,
        sort_by: str = "event_timestamp",
        sort_order: str = "desc",
    ) -> tuple[list[AnalyzedFeedback], int]:
        """Retrieve filtered, sorted, paginated feedback records and total count."""
        sort_col = SORTABLE_COLUMNS.get(sort_by)
        if sort_col is None:
            raise ValueError(f"Unsupported sort_by field: {sort_by}")

        filter_kwargs = {
            "sentiment": sentiment,
            "category": category,
            "priority": priority,
            "department": department,
            "customer_id": customer_id,
            "requires_escalation": requires_escalation,
            "start_date": start_date,
            "end_date": end_date,
            "search": search,
        }

        count_stmt = self._apply_filters(
            select(func.count()).select_from(AnalyzedFeedback),
            **filter_kwargs,
        )
        total_records = int((await session.execute(count_stmt)).scalar_one() or 0)

        order_expr = sort_col.desc() if sort_order == "desc" else sort_col.asc()
        tie_breaker = (
            AnalyzedFeedback.event_id.desc()
            if sort_order == "desc"
            else AnalyzedFeedback.event_id.asc()
        )
        data_stmt = (
            self._apply_filters(select(AnalyzedFeedback), **filter_kwargs)
            .order_by(order_expr, tie_breaker)
            .offset((page - 1) * page_size)
            .limit(page_size)
        )
        rows = list((await session.execute(data_stmt)).scalars().all())
        return rows, total_records
