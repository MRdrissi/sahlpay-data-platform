"""Configuration read from environment variables (no secret in code)."""

from pathlib import Path

from pydantic_settings import BaseSettings


class Settings(BaseSettings):
    """Variables: DATABASE_URL (required), KAFKA_BOOTSTRAP_SERVERS,
    KAFKA_TOPIC, MERCHANTS_SOURCE_PATH, S3_ENDPOINT_URL,
    MINIO_ROOT_USER, MINIO_ROOT_PASSWORD."""

    # e.g. postgresql+psycopg://user:password@localhost:5432/sahlpay
    database_url: str
    kafka_bootstrap_servers: str = "localhost:29092"
    # Configurable so that tests can publish to an isolated topic.
    kafka_topic: str = "transactions"

    # merchants.json loaded at startup when set (idempotent).
    merchants_source_path: Path | None = None

    # MinIO (S3 API) for the merchants.json export upload.
    s3_endpoint_url: str = "http://localhost:9000"
    minio_root_user: str | None = None
    minio_root_password: str | None = None
