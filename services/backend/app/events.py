"""Kafka publication of transaction events.

Same client and settings as producer/adapters/kafka_output.py
(kafka-python, acks=all, key tx_id, UTF-8 JSON value).
"""

import json
from typing import Protocol

from app.domain import Transaction


def to_event(tx: Transaction) -> dict:
    """Event value: transaction-event.schema.json."""

    return tx.model_dump(mode="json")


class EventPublisher(Protocol):
    def publish(self, tx: Transaction) -> None: ...

    def is_available(self) -> bool: ...

    def close(self) -> None: ...


class KafkaEventPublisher:
    """Publishes one event per call, synchronously (send, get, flush)."""

    def __init__(
            self,
            bootstrap_servers: str,
            topic: str,
            producer_factory=None,
            timeout_seconds: float = 10,
    ):
        self.bootstrap_servers = bootstrap_servers
        self.topic = topic
        self.timeout_seconds = timeout_seconds
        self._factory = producer_factory
        self._producer = None

    def _get_producer(self):
        # Created on first use: the API starts even if Kafka is down.
        if self._producer is None:
            factory = self._factory
            if factory is None:
                from kafka import KafkaProducer
                factory = KafkaProducer

            self._producer = factory(
                bootstrap_servers=self.bootstrap_servers.split(","),
                acks="all",
                retries=5,
                max_block_ms=int(self.timeout_seconds * 1000),
                key_serializer=lambda key: key.encode("utf-8"),
                value_serializer=lambda payload: json.dumps(
                    payload, ensure_ascii=False,
                ).encode("utf-8"),
            )
        return self._producer

    def publish(self, tx: Transaction) -> None:
        producer = self._get_producer()
        future = producer.send(self.topic, key=tx.tx_id, value=to_event(tx))
        future.get(timeout=self.timeout_seconds)  # raises if not acked
        producer.flush(timeout=self.timeout_seconds)

    def is_available(self) -> bool:
        """True when the broker answers and the topic exists."""
        try:
            return bool(self._get_producer().partitions_for(self.topic))
        except Exception:
            return False

    def close(self) -> None:
        if self._producer is not None:
            self._producer.close(timeout=self.timeout_seconds)
            self._producer = None
