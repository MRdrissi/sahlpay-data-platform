"""Service rules: publication after commit only, Kafka client settings."""

import json

import pytest

from app.api.schemas import TransactionCreate
from app.events import KafkaEventPublisher
from app.services import transactions as service
from tests.test_transactions_api import NEW_P2M


class FailingCommit(Exception):
    pass


def test_no_event_when_the_commit_fails(session_factory, publisher, monkeypatch):
    """Rollback: the publication happens after the commit, never before."""

    with session_factory() as session:
        def fail():
            raise FailingCommit()

        monkeypatch.setattr(session, "commit", fail)

        with pytest.raises(FailingCommit):
            service.create_transaction(
                session, publisher, TransactionCreate(**NEW_P2M)
            )

    assert publisher.published == []


def test_no_event_when_a_status_change_fails(session_factory, publisher, monkeypatch):
    with session_factory() as session:
        tx = service.create_transaction(
            session, publisher, TransactionCreate(**NEW_P2M)
        )
        monkeypatch.setattr(
            session, "commit", lambda: (_ for _ in ()).throw(FailingCommit())
        )
        with pytest.raises(FailingCommit):
            service.change_status(session, publisher, tx.tx_id, "AUTHORIZED")

    assert [t.status for t in publisher.published] == ["INITIATED"]
    with session_factory() as session:
        assert service.get_transaction(session, tx.tx_id).status == "INITIATED"


class FakeFuture:
    def get(self, timeout):
        return None


class FakeKafkaProducer:
    instances = []

    def __init__(self, **config):
        self.config = config
        self.sent = []
        self.flushed = 0
        FakeKafkaProducer.instances.append(self)

    def send(self, topic, key, value):
        self.sent.append((
            topic,
            self.config["key_serializer"](key),
            self.config["value_serializer"](value),
        ))
        return FakeFuture()

    def flush(self, timeout):
        self.flushed += 1


def test_kafka_publisher_key_value_and_flush(session_factory):
    publisher = KafkaEventPublisher(
        "kafka:9092", "isolated-topic", producer_factory=FakeKafkaProducer
    )
    with session_factory() as session:
        tx = service.create_transaction(
            session, publisher, TransactionCreate(**NEW_P2M)
        )

    producer = FakeKafkaProducer.instances[-1]
    ((topic, key, value),) = producer.sent

    assert producer.config["acks"] == "all"
    assert producer.config["bootstrap_servers"] == ["kafka:9092"]
    assert topic == "isolated-topic"
    assert key == tx.tx_id.encode()
    assert json.loads(value) == tx.model_dump(mode="json")
    assert producer.flushed == 1
