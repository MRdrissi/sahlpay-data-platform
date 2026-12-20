"""Shared fixtures: in-memory SQLite database and recording publisher."""

import pytest
from fastapi.testclient import TestClient

from app.config import Settings
from app.main import create_app


class RecordingPublisher:
    """Stands in for Kafka: keeps the published transactions."""

    def __init__(self):
        self.published = []
        self.available = True

    def publish(self, tx):
        self.published.append(tx)

    def is_available(self):
        return self.available

    def close(self):
        pass


@pytest.fixture
def publisher():
    return RecordingPublisher()


@pytest.fixture
def settings():
    return Settings(database_url="sqlite+pysqlite:///:memory:")


@pytest.fixture
def client(settings, publisher):
    with TestClient(create_app(settings, publisher)) as test_client:
        yield test_client


@pytest.fixture
def session_factory(client):
    return client.app.state.session_factory
