"""Configuration read from environment variables (no secret in code)."""

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Variables: DATABASE_URL (required), KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC."""

    # e.g. postgresql+psycopg://user:password@localhost:5432/sahlpay
    database_url: str
    kafka_bootstrap_servers: str = "localhost:29092"
    # Configurable so that tests can publish to an isolated topic.
    kafka_topic: str = "transactions"
