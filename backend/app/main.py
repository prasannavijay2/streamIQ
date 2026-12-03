"""FastAPI application entry point with lifespan, CORS, logging, and v1 routes."""

from contextlib import asynccontextmanager
import logging
from pathlib import Path
import time
import uuid

from fastapi import FastAPI, Request, Response
from fastapi.middleware.cors import CORSMiddleware
from fastapi.responses import FileResponse

from backend.app.api.v1.router import api_router
from backend.app.api.ws_feedback import router as ws_router
from backend.app.core.config import settings
from backend.app.core.exceptions import register_exception_handlers
from backend.app.core.logging import configure_logging
from backend.app.core.metrics import (
    HTTP_REQUEST_DURATION_SECONDS,
    HTTP_REQUESTS_TOTAL,
    render_prometheus_metrics,
)
from backend.app.db.session import dispose_engine
from backend.app.services.ai_service import AIService
from backend.app.services.groq_service import GroqService
from backend.app.services.kafka_service import KafkaService
from backend.app.services.lag_monitor import ConsumerLagMonitor
from backend.app.services.live_stream_service import LiveStreamService

configure_logging("streamiq-api")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Initialize and cleanly shut down process-wide Kafka, Groq, WS, and lag monitor resources."""
    kafka_service = KafkaService()
    kafka_service.startup()
    groq_service = GroqService(service_name="fastapi")
    groq_service.startup()
    ai_service = AIService(groq_service=groq_service)
    live_stream_service = LiveStreamService()
    live_stream_service.startup()
    lag_monitor = ConsumerLagMonitor()
    lag_monitor.start()

    app.state.kafka_service = kafka_service
    app.state.groq_service = groq_service
    app.state.ai_service = ai_service
    app.state.live_stream_service = live_stream_service
    app.state.lag_monitor = lag_monitor
    try:
        yield
    finally:
        await lag_monitor.shutdown()
        await live_stream_service.shutdown()
        await groq_service.shutdown()
        await kafka_service.shutdown()
        await dispose_engine()


app = FastAPI(
    title=settings.APP_NAME,
    version=settings.APP_VERSION,
    description="Real-Time AI Feedback Intelligence System API",
    docs_url="/docs",
    redoc_url="/redoc",
    openapi_url="/openapi.json",
    lifespan=lifespan,
)

app.add_middleware(
    CORSMiddleware,
    allow_origins=settings.CORS_ORIGINS,
    allow_credentials=True,
    allow_methods=["*"],
    allow_headers=["*"],
)


@app.middleware("http")
async def request_logging_middleware(request: Request, call_next):
    """Attach a correlation request_id, log structured timing, and record Prometheus HTTP metrics."""
    request_id = request.headers.get("X-Request-ID") or str(uuid.uuid4())
    request.state.request_id = request_id
    start = time.monotonic()

    response = await call_next(request)
    duration_seconds = max(0.0, time.monotonic() - start)
    duration_ms = round(duration_seconds * 1000, 2)
    response.headers["X-Request-ID"] = request_id

    route = request.scope.get("route")
    route_template = getattr(route, "path", None) or request.url.path
    if route_template != "/metrics":
        HTTP_REQUESTS_TOTAL.labels(
            method=request.method,
            route=route_template,
            status_code=str(response.status_code),
        ).inc()
        HTTP_REQUEST_DURATION_SECONDS.labels(
            method=request.method,
            route=route_template,
        ).observe(duration_seconds)

    logger.info(
        "request_id=%s method=%s path=%s status=%d duration_ms=%.2f",
        request_id,
        request.method,
        route_template,
        response.status_code,
        duration_ms,
    )
    return response


register_exception_handlers(app)
app.include_router(api_router, prefix=settings.API_V1_PREFIX)
app.include_router(ws_router)


@app.get("/ws-test", include_in_schema=False)
def websocket_test_page() -> FileResponse:
    """Serve development-only WebSocket test client from an allowed localhost origin."""
    html_path = Path(__file__).resolve().parents[2] / "docs" / "websocket-test.html"
    return FileResponse(html_path)


@app.get("/", tags=["System"])
def read_root() -> dict[str, str]:
    """Return application name, version, and running status."""
    return {
        "application": settings.APP_NAME,
        "version": settings.APP_VERSION,
        "status": "running",
    }


@app.get("/health", tags=["System"])
def health_check() -> dict[str, str]:
    """Return application liveness status (independent of Kafka dependency health)."""
    return {"status": "healthy"}


@app.get("/metrics", tags=["Monitoring"], include_in_schema=False)
def prometheus_metrics() -> Response:
    """Expose Prometheus metrics for the FastAPI process."""
    payload, content_type = render_prometheus_metrics()
    return Response(content=payload, media_type=content_type)
