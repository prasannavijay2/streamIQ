"""Version 1 business intelligence analytics endpoints."""

from datetime import datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.api.dependencies import get_analytics_service
from backend.app.db.session import get_db_session
from backend.app.schemas.analytics import (
    AIPerformanceResponse,
    AnalyticsOverviewResponse,
    CategoryBreakdownResponse,
    DepartmentBreakdownResponse,
    PriorityBreakdownResponse,
    SentimentBreakdownResponse,
    TrendsResponse,
)
from backend.app.schemas.feedback import PaginatedFeedbackResponse
from backend.app.services.analytics_service import AnalyticsService

router = APIRouter(prefix="/analytics", tags=["Analytics"])


@router.get("/overview", response_model=AnalyticsOverviewResponse)
async def analytics_overview(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> AnalyticsOverviewResponse:
    """Return high-level summary metrics over persisted analyzed feedback."""
    return await analytics.get_overview(session, start_date=start_date, end_date=end_date)


@router.get("/sentiment", response_model=SentimentBreakdownResponse)
async def analytics_sentiment(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> SentimentBreakdownResponse:
    """Return sentiment counts and percentages."""
    return await analytics.get_sentiment_breakdown(
        session, start_date=start_date, end_date=end_date
    )


@router.get("/categories", response_model=CategoryBreakdownResponse)
async def analytics_categories(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> CategoryBreakdownResponse:
    """Return category counts ordered by frequency."""
    return await analytics.get_category_breakdown(
        session, start_date=start_date, end_date=end_date
    )


@router.get("/priorities", response_model=PriorityBreakdownResponse)
async def analytics_priorities(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> PriorityBreakdownResponse:
    """Return low, medium, high, and critical feedback counts."""
    return await analytics.get_priority_breakdown(
        session, start_date=start_date, end_date=end_date
    )


@router.get("/departments", response_model=DepartmentBreakdownResponse)
async def analytics_departments(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> DepartmentBreakdownResponse:
    """Return department-wise feedback counts."""
    return await analytics.get_department_breakdown(
        session, start_date=start_date, end_date=end_date
    )


@router.get("/trends", response_model=TrendsResponse)
async def analytics_trends(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    interval: Literal["hour", "day"] = "day",
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> TrendsResponse:
    """Return UTC time-series counts with missing buckets zero-filled."""
    return await analytics.get_trends(
        session, interval=interval, start_date=start_date, end_date=end_date
    )


@router.get("/escalations", response_model=PaginatedFeedbackResponse)
async def analytics_escalations(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> PaginatedFeedbackResponse:
    """Return paginated feedback requiring escalation."""
    return await analytics.get_escalations(
        session,
        page=page,
        page_size=page_size,
        start_date=start_date,
        end_date=end_date,
    )


@router.get("/ai-performance", response_model=AIPerformanceResponse)
async def analytics_ai_performance(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    analytics: Annotated[AnalyticsService, Depends(get_analytics_service)],
    start_date: datetime | None = None,
    end_date: datetime | None = None,
) -> AIPerformanceResponse:
    """Return database-derived AI latency, token, and model-wise counts."""
    return await analytics.get_ai_performance(
        session, start_date=start_date, end_date=end_date
    )
