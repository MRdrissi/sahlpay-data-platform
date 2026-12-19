"""Opt-in: real Kafka, isolated topic, events checked against the schema.

    $env:SAHLPAY_RUN_KAFKA_TESTS = "1"   (Kafka on localhost:29092)

A new topic sahlpay-backend-test-<uuid> is created and kept as evidence.
"""

import json
import os
import uuid

import pytest
from fastapi.testclient import TestClient
from jsonschema import Draft202012Validator

from app.config import Settings
from app.main import create_app
from tests.test_event_contract import SCHEMA
from tests.test_transactions_api import NEW_P2M


BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")

pytestmark = pytest.mark.skipif(
    os.environ.get("SAHLPAY_RUN_KAFKA_TESTS") != "1",
    reason="Real Kafka test: set SAHLPAY_RUN_KAFKA_TESTS=1",
)


@pytest.fixture
def topic():
    from kafka.admin import KafkaAdminClient, NewTopic

    name = f"sahlpay-backend-test-{uuid.uuid4().hex}"
    admin = KafkaAdminClient(bootstrap_servers=BOOTSTRAP)
    try:
        admin.create_topics([NewTopic(name, num_partitions=1, replication_factor=1)])
    finally:
        admin.close()
    return name


def read_all(topic):
    from kafka import KafkaConsumer

    consumer = KafkaConsumer(
        topic,
        bootstrap_servers=BOOTSTRAP,
        auto_offset_reset="earliest",
        enable_auto_commit=False,
        consumer_timeout_ms=5000,
    )
    try:
        return [(m.key.decode(), json.loads(m.value)) for m in consumer]
    finally:
        consumer.close()


def test_one_schema_valid_event_per_transition(topic):
    settings = Settings(
        database_url="sqlite+pysqlite:///:memory:",
        kafka_bootstrap_servers=BOOTSTRAP,
        kafka_topic=topic,
    )
    with TestClient(create_app(settings)) as client:
        assert client.get("/health").json()["kafka"] == "ok"

        tx_id = client.post("/transactions", json=NEW_P2M).json()["tx_id"]
        for status in ("AUTHORIZED", "COMPLETED"):
            assert client.post(
                f"/transactions/{tx_id}/status", json={"status": status}
            ).status_code == 200
        # Forbidden transition and invalid creation: no event.
        assert client.post(
            f"/transactions/{tx_id}/status", json={"status": "INITIATED"}
        ).status_code == 409
        assert client.post(
            "/transactions", json={**NEW_P2M, "payee_id": "W-1"}
        ).status_code == 400

    messages = read_all(topic)
    print(f"\nTopic {topic}:")
    for key, event in messages:
        print(f"  key={key} status={event['status']} event_time={event['event_time']}")

    assert [(k, e["status"]) for k, e in messages] == [
        (tx_id, "INITIATED"), (tx_id, "AUTHORIZED"), (tx_id, "COMPLETED"),
    ]
    validator = Draft202012Validator(SCHEMA)
    for _, event in messages:
        validator.validate(event)
