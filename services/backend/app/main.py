"""FastAPI application.

    uvicorn app.main:app      (from services/backend, DATABASE_URL set)
"""

from contextlib import asynccontextmanager

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from app.api import health, merchants, transactions
from app.config import Settings
from app.db import init_schema, make_engine, make_session_factory
from app.events import EventPublisher, KafkaEventPublisher
from app.services.errors import (
    BusinessRuleError,
    ConflictError,
    NotFoundError,
)


API_VERSION = "1.0.0"

ERROR_STATUS = {
    BusinessRuleError: 400,
    NotFoundError: 404,
    ConflictError: 409,
}


def create_app(
        settings: Settings | None = None,
        publisher: EventPublisher | None = None,
) -> FastAPI:
    """Settings and publisher are resolved at startup (tests inject them)."""

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        app.state.settings = settings or Settings()
        engine = make_engine(app.state.settings.database_url)
        init_schema(engine)
        app.state.session_factory = make_session_factory(engine)
        app.state.publisher = publisher or KafkaEventPublisher(
            app.state.settings.kafka_bootstrap_servers,
            app.state.settings.kafka_topic,
        )
        try:
            yield
        finally:
            app.state.publisher.close()
            engine.dispose()

    app = FastAPI(
        title="SahlPay Backend",
        version=API_VERSION,
        description=(
            "Transactions and merchants API. Each status change is "
            "published to the Kafka topic `transactions`."
        ),
        lifespan=lifespan,
    )

    for error, code in ERROR_STATUS.items():
        app.add_exception_handler(error, _error_handler(code))

    app.include_router(health.router)
    app.include_router(transactions.router)
    app.include_router(merchants.router)
    return app


def _error_handler(status_code: int):
    async def handler(request: Request, exc: Exception) -> JSONResponse:
        return JSONResponse(
            status_code=status_code, content={"detail": str(exc)}
        )

    return handler


app = create_app()
