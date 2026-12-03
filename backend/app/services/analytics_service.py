"""SQL-aggregated analytics service for persisted AI-analyzed feedback."""

from datetime import datetime, timedelta, timezone
import math
from typing import Any, Literal

from sqlalchemy import Select, case, func, literal_column, select
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.core.exceptions import InvalidInputError
from backend.app.db.repository import FeedbackRepository
from backend.app.models.analyzed_feedback import AnalyzedFeedback
from backend.app.schemas.analytics import (
    AIPerformanceResponse,
    AnalyticsOverviewResponse,
    CategoryBreakdownResponse,
    CategoryCountItem,
    DepartmentBreakdownResponse,
    DepartmentCountItem,
    ModelCountItem,
    PriorityBreakdownResponse,
    SentimentBreakdownResponse,
    SentimentCountItem,
    TrendBucketItem,
    TrendsResponse,
)
from backend.app.schemas.feedback import PaginatedFeedbackResponse, StoredFeedbackItem


def _apply_date_range(
    stmt: Select[Any],
    start_date: datetime | None,
    end_date: datetime | None,
) -> Select[Any]:
    if start_date is not None and end_date is not None and start_date > end_date:
        raise InvalidInputError("start_date must be earlier than or equal to end_date.")
    if start_date is not None:
        stmt = stmt.where(AnalyzedFeedback.event_timestamp >= start_date)
    if end_date is not None:
        stmt = stmt.where(AnalyzedFeedback.event_timestamp <= end_date)
    return stmt


def _pct(part: int, total: int) -> float:
    return round((part / total) * 100.0, 2) if total > 0 else 0.0


def _truncate_utc(dt: datetime, interval: Literal["hour", "day"]) -> datetime:
    utc_dt = dt.astimezone(timezone.utc)
    if interval == "hour":
        return utc_dt.replace(minute=0, second=0, microsecond=0)
    return utc_dt.replace(hour=0, minute=0, second=0, microsecond=0)


class AnalyticsService:
    """Computes business intelligence metrics using SQL aggregation queries."""

    def __init__(self, repository: FeedbackRepository | None = None) -> None:
        self._repo = repository or FeedbackRepository()

    async def get_overview(
        self,
        session: AsyncSession,
        *,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> AnalyticsOverviewResponse:
        """Compute overview counts, sentiment percentages, latency, tokens, and top category."""
        agg_stmt = _apply_date_range(
            select(
                func.count().label("total"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "positive", 1), else_=0)),
                    0,
                ).label("pos"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "negative", 1), else_=0)),
                    0,
                ).label("neg"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "neutral", 1), else_=0)),
                    0,
                ).label("neu"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "mixed", 1), else_=0)),
                    0,
                ).label("mix"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.priority == "high", 1), else_=0)),
                    0,
                ).label("high"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.priority == "critical", 1), else_=0)),
                    0,
                ).label("crit"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.requires_escalation.is_(True), 1), else_=0)),
                    0,
                ).label("esc"),
                func.avg(AnalyzedFeedback.processing_latency_ms).label("avg_lat"),
                func.sum(AnalyzedFeedback.total_tokens).label("sum_tok"),
            ),
            start_date,
            end_date,
        )
        row = (await session.execute(agg_stmt)).one()
        total = int(row.total or 0)
        pos = int(row.pos or 0)
        neg = int(row.neg or 0)

        top_cat_stmt = (
            _apply_date_range(
                select(AnalyzedFeedback.category, func.count().label("cnt")),
                start_date,
                end_date,
            )
            .group_by(AnalyzedFeedback.category)
            .order_by(func.count().desc(), AnalyzedFeedback.category.asc())
            .limit(1)
        )
        top_cat_row = (await session.execute(top_cat_stmt)).first()

        return AnalyticsOverviewResponse(
            total_analyzed=total,
            positive_count=pos,
            negative_count=neg,
            neutral_count=int(row.neu or 0),
            mixed_count=int(row.mix or 0),
            positive_percentage=_pct(pos, total),
            negative_percentage=_pct(neg, total),
            high_priority_count=int(row.high or 0),
            critical_priority_count=int(row.crit or 0),
            escalation_count=int(row.esc or 0),
            avg_processing_latency_ms=(
                round(float(row.avg_lat), 2) if row.avg_lat is not None else None
            ),
            total_token_usage=int(row.sum_tok) if row.sum_tok is not None else None,
            most_frequent_category=top_cat_row.category if top_cat_row else None,
        )

    async def get_sentiment_breakdown(
        self,
        session: AsyncSession,
        *,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> SentimentBreakdownResponse:
        stmt = (
            _apply_date_range(
                select(AnalyzedFeedback.sentiment, func.count().label("cnt")),
                start_date,
                end_date,
            )
            .group_by(AnalyzedFeedback.sentiment)
        )
        rows = (await session.execute(stmt)).all()
        counts = {r.sentiment: int(r.cnt) for r in rows}
        total = sum(counts.values())
        ordered = ("positive", "negative", "neutral", "mixed")
        items = [
            SentimentCountItem(
                sentiment=s,
                count=counts.get(s, 0),
                percentage=_pct(counts.get(s, 0), total),
            )
            for s in ordered
        ]
        return SentimentBreakdownResponse(total_analyzed=total, items=items)

    async def get_category_breakdown(
        self,
        session: AsyncSession,
        *,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> CategoryBreakdownResponse:
        stmt = (
            _apply_date_range(
                select(AnalyzedFeedback.category, func.count().label("cnt")),
                start_date,
                end_date,
            )
            .group_by(AnalyzedFeedback.category)
            .order_by(func.count().desc(), AnalyzedFeedback.category.asc())
        )
        rows = (await session.execute(stmt)).all()
        items = [CategoryCountItem(category=r.category, count=int(r.cnt)) for r in rows]
        return CategoryBreakdownResponse(
            total_analyzed=sum(i.count for i in items),
            items=items,
        )

    async def get_priority_breakdown(
        self,
        session: AsyncSession,
        *,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> PriorityBreakdownResponse:
        stmt = (
            _apply_date_range(
                select(AnalyzedFeedback.priority, func.count().label("cnt")),
                start_date,
                end_date,
            )
            .group_by(AnalyzedFeedback.priority)
        )
        rows = (await session.execute(stmt)).all()
        counts = {r.priority: int(r.cnt) for r in rows}
        total = sum(counts.values())
        return PriorityBreakdownResponse(
            total_analyzed=total,
            low=counts.get("low", 0),
            medium=counts.get("medium", 0),
            high=counts.get("high", 0),
            critical=counts.get("critical", 0),
        )

    async def get_department_breakdown(
        self,
        session: AsyncSession,
        *,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> DepartmentBreakdownResponse:
        stmt = (
            _apply_date_range(
                select(AnalyzedFeedback.department, func.count().label("cnt")),
                start_date,
                end_date,
            )
            .group_by(AnalyzedFeedback.department)
            .order_by(func.count().desc(), AnalyzedFeedback.department.asc())
        )
        rows = (await session.execute(stmt)).all()
        items = [DepartmentCountItem(department=r.department, count=int(r.cnt)) for r in rows]
        return DepartmentBreakdownResponse(
            total_analyzed=sum(i.count for i in items),
            items=items,
        )

    async def get_trends(
        self,
        session: AsyncSession,
        *,
        interval: Literal["hour", "day"] = "day",
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> TrendsResponse:
        now = datetime.now(timezone.utc)
        eff_end = _truncate_utc(end_date or now, interval)
        default_span = timedelta(hours=23) if interval == "hour" else timedelta(days=6)
        eff_start = _truncate_utc(start_date or (eff_end - default_span), interval)
        if eff_start > eff_end:
            raise InvalidInputError("start_date must be earlier than or equal to end_date.")

        step = timedelta(hours=1) if interval == "hour" else timedelta(days=1)
        max_buckets = 168 if interval == "hour" else 90
        if ((eff_end - eff_start) // step) + 1 > max_buckets:
            raise InvalidInputError(
                f"Date range exceeds maximum of {max_buckets} buckets for interval='{interval}'."
            )

        utc_ts = func.timezone("UTC", AnalyzedFeedback.event_timestamp)
        bucket_expr = func.date_trunc(literal_column(f"'{interval}'"), utc_ts).label("bucket")
        stmt = (
            select(
                bucket_expr,
                func.count().label("total"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "positive", 1), else_=0)),
                    0,
                ).label("pos"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "negative", 1), else_=0)),
                    0,
                ).label("neg"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "neutral", 1), else_=0)),
                    0,
                ).label("neu"),
                func.coalesce(
                    func.sum(case((AnalyzedFeedback.sentiment == "mixed", 1), else_=0)),
                    0,
                ).label("mix"),
            )
            .where(AnalyzedFeedback.event_timestamp >= eff_start)
            .where(AnalyzedFeedback.event_timestamp < eff_end + step)
            .group_by(bucket_expr)
            .order_by(bucket_expr.asc())
        )
        rows = (await session.execute(stmt)).all()
        by_bucket: dict[datetime, TrendBucketItem] = {}
        for r in rows:
            b = r.bucket
            if b.tzinfo is None:
                b = b.replace(tzinfo=timezone.utc)
            by_bucket[b] = TrendBucketItem(
                bucket_start=b,
                total=int(r.total),
                positive=int(r.pos),
                negative=int(r.neg),
                neutral=int(r.neu),
                mixed=int(r.mix),
            )

        buckets: list[TrendBucketItem] = []
        cursor = eff_start
        while cursor <= eff_end:
            buckets.append(
                by_bucket.get(
                    cursor,
                    TrendBucketItem(
                        bucket_start=cursor,
                        total=0,
                        positive=0,
                        negative=0,
                        neutral=0,
                        mixed=0,
                    ),
                )
            )
            cursor += step
        return TrendsResponse(interval=interval, buckets=buckets)

    async def get_escalations(
        self,
        session: AsyncSession,
        *,
        page: int = 1,
        page_size: int = 20,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> PaginatedFeedbackResponse:
        if start_date is not None and end_date is not None and start_date > end_date:
            raise InvalidInputError("start_date must be earlier than or equal to end_date.")
        rows, total = await self._repo.list_feedback(
            session,
            page=page,
            page_size=page_size,
            requires_escalation=True,
            start_date=start_date,
            end_date=end_date,
            sort_by="event_timestamp",
            sort_order="desc",
        )
        total_pages = math.ceil(total / page_size) if total > 0 else 0
        return PaginatedFeedbackResponse(
            items=[StoredFeedbackItem.model_validate(r) for r in rows],
            page=page,
            page_size=page_size,
            total_records=total,
            total_pages=total_pages,
            has_next=page < total_pages,
            has_previous=page > 1 and total_pages > 0,
        )

    async def get_ai_performance(
        self,
        session: AsyncSession,
        *,
        start_date: datetime | None = None,
        end_date: datetime | None = None,
    ) -> AIPerformanceResponse:
        stmt = _apply_date_range(
            select(
                func.count().label("cnt"),
                func.avg(AnalyzedFeedback.processing_latency_ms).label("avg_lat"),
                func.min(AnalyzedFeedback.processing_latency_ms).label("min_lat"),
                func.max(AnalyzedFeedback.processing_latency_ms).label("max_lat"),
                func.percentile_cont(0.95)
                .within_group(AnalyzedFeedback.processing_latency_ms)
                .label("p95_lat"),
                func.sum(AnalyzedFeedback.input_tokens).label("in_tok"),
                func.sum(AnalyzedFeedback.output_tokens).label("out_tok"),
                func.sum(AnalyzedFeedback.total_tokens).label("tot_tok"),
            ),
            start_date,
            end_date,
        )
        row = (await session.execute(stmt)).one()

        model_stmt = (
            _apply_date_range(
                select(AnalyzedFeedback.model_name, func.count().label("cnt")),
                start_date,
                end_date,
            )
            .group_by(AnalyzedFeedback.model_name)
            .order_by(func.count().desc(), AnalyzedFeedback.model_name.asc())
        )
        model_rows = (await session.execute(model_stmt)).all()

        return AIPerformanceResponse(
            stored_event_count=int(row.cnt or 0),
            avg_latency_ms=round(float(row.avg_lat), 2) if row.avg_lat is not None else None,
            min_latency_ms=round(float(row.min_lat), 2) if row.min_lat is not None else None,
            max_latency_ms=round(float(row.max_lat), 2) if row.max_lat is not None else None,
            p95_latency_ms=round(float(row.p95_lat), 2) if row.p95_lat is not None else None,
            total_input_tokens=int(row.in_tok) if row.in_tok is not None else None,
            total_output_tokens=int(row.out_tok) if row.out_tok is not None else None,
            total_tokens=int(row.tot_tok) if row.tot_tok is not None else None,
            model_counts=[
                ModelCountItem(model_name=r.model_name, count=int(r.cnt))
                for r in model_rows
            ],
        )
