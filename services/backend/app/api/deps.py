"""FastAPI dependencies built from the application state."""

from fastapi import Request

from app.db import get_session
from app.events import EventPublisher


def get_publisher(request: Request) -> EventPublisher:
    return request.app.state.publisher


__all__ = ["get_publisher", "get_session"]
