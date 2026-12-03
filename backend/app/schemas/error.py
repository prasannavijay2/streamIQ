"""Centralized JSON error response schemas."""

from datetime import datetime
from typing import Any

from pydantic import BaseModel


class ErrorDetail(BaseModel):
    """Structured error payload."""

    code: str
    message: str
    details: Any | None = None


class ErrorResponse(BaseModel):
    """Consistent JSON error envelope returned by centralized exception handlers."""

    success: bool = False
    error: ErrorDetail
    request_id: str
    timestamp: datetime
