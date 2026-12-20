"""Technical health endpoint (excluded from the OpenAPI contract)."""

from fastapi import APIRouter, Depends, Request
from fastapi.responses import JSONResponse
from sqlalchemy import text
from sqlalchemy.orm import Session

from app.api.deps import get_publisher, get_session
from app.events import EventPublisher


router = APIRouter()


@router.get("/health", include_in_schema=False)
def health(
        request: Request,
        session: Session = Depends(get_session),
        publisher: EventPublisher = Depends(get_publisher),
) -> JSONResponse:
    """200 when PostgreSQL and Kafka are reachable, 503 otherwise."""

    try:
        session.execute(text("SELECT 1"))
        database = "ok"
    except Exception:
        database = "unavailable"

    kafka = "ok" if publisher.is_available() else "unavailable"
    healthy = database == "ok" and kafka == "ok"

    return JSONResponse(
        status_code=200 if healthy else 503,
        content={
            "status": "ok" if healthy else "error",
            "database": database,
            "kafka": kafka,
            "topic": request.app.state.settings.kafka_topic,
        },
    )
