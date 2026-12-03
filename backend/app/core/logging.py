"""Centralized structured logging and secret redaction for StreamIQ services."""

from datetime import datetime, timezone
import json
import logging
import re
from typing import Any

from backend.app.core.config import settings

_SECRET_PATTERNS: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"gsk_[A-Za-z0-9_-]+"), "[REDACTED_API_KEY]"),
    (re.compile(r"Bearer\s+[A-Za-z0-9._-]+", re.IGNORECASE), "Bearer [REDACTED]"),
    (
        re.compile(r"(postgresql(?:\+\w+)?://[^:\s]+:)([^@\s]+)(@)"),
        r"\1[REDACTED]\3",
    ),
    (
        re.compile(
            r"(?i)\b(api_key|apikey|password|passwd|secret|authorization)\b\s*[:=]\s*([^\s,;\"']+)"
        ),
        r"\1=[REDACTED]",
    ),
)

_CONTEXT_FIELDS = (
    "operation",
    "request_id",
    "event_id",
    "topic",
    "partition",
    "offset",
    "consumer_group",
    "duration_ms",
    "retry_attempt",
    "error_code",
    "exception_type",
)


def sanitize_log_text(value: str, max_length: int | None = None) -> str:
    """Redact API keys, credentials, and auth headers from log text."""
    cleaned = value
    for pattern, replacement in _SECRET_PATTERNS:
        cleaned = pattern.sub(replacement, cleaned)
    if max_length is not None and len(cleaned) > max_length:
        return cleaned[: max(0, max_length - 3)] + "..."
    return cleaned


class SecretRedactionFilter(logging.Filter):
    """Logging filter that redacts sensitive secrets from log messages."""

    def filter(self, record: logging.LogRecord) -> bool:
        try:
            rendered = record.getMessage()
        except Exception:
            rendered = str(record.msg)
        sanitized = sanitize_log_text(rendered)
        if sanitized != rendered:
            record.msg = sanitized
            record.args = ()
        return True


class StructuredFormatter(logging.Formatter):
    """Formats logs as readable local dev lines or structured JSON records."""

    def __init__(self, service_name: str, log_format: str = "text") -> None:
        super().__init__()
        self.service_name = service_name
        self.log_format = (log_format or "text").strip().lower()

    def format(self, record: logging.LogRecord) -> str:
        ts = datetime.fromtimestamp(record.created, tz=timezone.utc).isoformat()
        message = sanitize_log_text(record.getMessage())
        context: dict[str, Any] = {}
        for field in _CONTEXT_FIELDS:
            val = getattr(record, field, None)
            if val is not None:
                context[field] = val

        if self.log_format == "json":
            payload: dict[str, Any] = {
                "timestamp": ts,
                "level": record.levelname,
                "service": self.service_name,
                "logger": record.name,
                "message": message,
            }
            payload.update(context)
            if record.exc_info:
                payload["exception"] = sanitize_log_text(self.formatException(record.exc_info))
            return json.dumps(payload, default=str)

        ctx_str = " ".join(f"{k}={v}" for k, v in context.items())
        base = f"{ts} | {record.levelname} | {self.service_name} | {record.name}"
        if ctx_str:
            base = f"{base} | {ctx_str}"
        line = f"{base} | {message}"
        if record.exc_info:
            line = f"{line}\n{sanitize_log_text(self.formatException(record.exc_info))}"
        return line


def configure_logging(
    service_name: str,
    level: int = logging.INFO,
    log_format: str | None = None,
) -> None:
    """Configure root logging with secret redaction and consistent StreamIQ formatting."""
    chosen_format = (log_format or settings.LOG_FORMAT or "text").strip().lower()
    handler = logging.StreamHandler()
    handler.setFormatter(StructuredFormatter(service_name=service_name, log_format=chosen_format))
    handler.addFilter(SecretRedactionFilter())

    root = logging.getLogger()
    root.handlers.clear()
    root.addHandler(handler)
    root.setLevel(level)
