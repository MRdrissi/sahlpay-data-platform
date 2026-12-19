"""FastAPI application."""

from fastapi import FastAPI

from app.api import merchants, transactions


API_VERSION = "1.0.0"


def create_app() -> FastAPI:
    app = FastAPI(
        title="SahlPay Backend",
        version=API_VERSION,
        description=(
            "Transactions and merchants API. Each status change is "
            "published to the Kafka topic `transactions`."
        ),
    )
    app.include_router(transactions.router)
    app.include_router(merchants.router)
    return app


app = create_app()
