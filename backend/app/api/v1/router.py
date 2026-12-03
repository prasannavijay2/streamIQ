"""API v1 router registration."""

from fastapi import APIRouter

from backend.app.api.v1 import ai, analytics, database, feedback, kafka, monitoring, websocket

api_router = APIRouter()
api_router.include_router(feedback.router)
api_router.include_router(kafka.router)
api_router.include_router(ai.router)
api_router.include_router(analytics.router)
api_router.include_router(database.router)
api_router.include_router(websocket.router)
api_router.include_router(monitoring.router)
