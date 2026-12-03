"""Version 1 feedback ingestion and historical query endpoints."""

from datetime import datetime
import math
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Query, Request, Response, status
from sqlalchemy.ext.asyncio import AsyncSession

from backend.app.api.dependencies import get_feedback_repository, get_feedback_service
from backend.app.core.exceptions import InvalidInputError, NotFoundError
from backend.app.db.repository import FeedbackRepository, SORTABLE_COLUMNS
from backend.app.db.session import get_db_session
from backend.app.schemas.feedback import (
    FeedbackBatchRequest,
    FeedbackBatchResponse,
    FeedbackCreateRequest,
    FeedbackPublishResponse,
    PaginatedFeedbackResponse,
    StoredFeedbackItem,
)
from backend.app.services.feedback_service import FeedbackService
from streaming.schemas import (
    CategoryType,
    DepartmentType,
    PriorityType,
    SentimentType,
)

router = APIRouter(prefix="/feedback", tags=["Feedback"])


@router.post(
    "",
    response_model=FeedbackPublishResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Publish a single customer feedback event",
)
async def publish_feedback(
    payload: FeedbackCreateRequest,
    request: Request,
    feedback_service: Annotated[FeedbackService, Depends(get_feedback_service)],
) -> FeedbackPublishResponse:
    """Accept a single feedback event and publish it to Kafka with broker confirmation."""
    request_id = getattr(request.state, "request_id", "unknown")
    return await feedback_service.publish_single(payload, request_id=request_id)


@router.post(
    "/batch",
    response_model=FeedbackBatchResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Publish a batch of up to 100 feedback events (non-atomic)",
)
async def publish_feedback_batch(
    payload: FeedbackBatchRequest,
    request: Request,
    response: Response,
    feedback_service: Annotated[FeedbackService, Depends(get_feedback_service)],
) -> FeedbackBatchResponse:
    """Publish each event independently.

    HTTP status behavior:
    - 202 Accepted: all events delivered and confirmed by Kafka.
    - 207 Multi-Status: partial success (some delivered, some failed/unknown).
    - 504 Gateway Timeout: all events timed out with unknown outcomes.
    - 503 Service Unavailable: zero events delivered (all failed or mixed failure/timeout).
    """
    request_id = getattr(request.state, "request_id", "unknown")
    result = await feedback_service.publish_batch(payload, request_id=request_id)

    if result.failed_count == 0 and result.unknown_count == 0:
        response.status_code = status.HTTP_202_ACCEPTED
    elif result.delivered_count > 0:
        response.status_code = status.HTTP_207_MULTI_STATUS
    elif result.unknown_count == result.total:
        response.status_code = status.HTTP_504_GATEWAY_TIMEOUT
    else:
        response.status_code = status.HTTP_503_SERVICE_UNAVAILABLE

    return result


@router.get(
    "",
    response_model=PaginatedFeedbackResponse,
    summary="List persisted AI-analyzed feedback with filtering and pagination",
)
async def list_feedback(
    session: Annotated[AsyncSession, Depends(get_db_session)],
    repository: Annotated[FeedbackRepository, Depends(get_feedback_repository)],
    page: Annotated[int, Query(ge=1)] = 1,
    page_size: Annotated[int, Query(ge=1, le=100)] = 20,
    sentiment: SentimentType | None = None,
    category: CategoryType | None = None,
    priority: PriorityType | None = None,
    department: DepartmentType | None = None,
    customer_id: Annotated[str | None, Query(max_length=128)] = None,
    requires_escalation: bool | None = None,
    start_date: datetime | None = None,
    end_date: datetime | None = None,
    search: Annotated[str | None, Query(max_length=200)] = None,
    sort_by: str = "event_timestamp",
    sort_order: Literal["asc", "desc"] = "desc",
) -> PaginatedFeedbackResponse:
    """Retrieve paginated, filtered, and sorted analyzed feedback from PostgreSQL."""
    if sort_by not in SORTABLE_COLUMNS:
        raise InvalidInputError(
            f"Unsupported sort_by='{sort_by}'. Allowed: {sorted(SORTABLE_COLUMNS.keys())}"
        )
    if start_date is not None and end_date is not None and start_date > end_date:
        raise InvalidInputError("start_date must be earlier than or equal to end_date.")

    rows, total = await repository.list_feedback(
        session,
        page=page,
        page_size=page_size,
        sentiment=sentiment,
        category=category,
        priority=priority,
        department=department,
        customer_id=customer_id,
        requires_escalation=requires_escalation,
        start_date=start_date,
        end_date=end_date,
        search=search,
        sort_by=sort_by,
        sort_order=sort_order,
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


@router.get(
    "/{event_id}",
    response_model=StoredFeedbackItem,
    summary="Retrieve a single persisted feedback record by event_id",
)
async def get_feedback_by_id(
    event_id: str,
    session: Annotated[AsyncSession, Depends(get_db_session)],
    repository: Annotated[FeedbackRepository, Depends(get_feedback_repository)],
) -> StoredFeedbackItem:
    """Return the complete stored feedback record or 404 if not found."""
    record = await repository.get_by_event_id(session, event_id)
    if record is None:
        raise NotFoundError(f"Feedback event '{event_id}' was not found.")
    return StoredFeedbackItem.model_validate(record)
