"""US-14: Integration test against a running Kafka broker."""

import json
import subprocess
import sys
import time
import unittest

from collections import Counter
from datetime import datetime
from pathlib import Path
from tempfile import TemporaryDirectory

from kafka import KafkaConsumer, TopicPartition

from ..validation.validate_history import validate


BOOTSTRAP_SERVERS = "localhost:29092"
TOPIC = "transactions"
EVENT_COUNT = 1000
TARGET_RATE = 20


class TestKafkaIntegration(unittest.TestCase):

    def test_continuous_publication(self):

        consumer = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            enable_auto_commit=False,
            group_id=None,
            value_deserializer=lambda value: json.loads(
                value.decode("utf-8")
            ),
        )

        self.addCleanup(consumer.close)

        # 1. Validate topic configuration.
        partitions = consumer.partitions_for_topic(TOPIC)

        self.assertEqual(partitions, {0, 1, 2})

        topic_partitions = [
            TopicPartition(TOPIC, partition)
            for partition in sorted(partitions)
        ]

        consumer.assign(topic_partitions)

        # 2. Capture offsets before publication.
        start_offsets = consumer.end_offsets(topic_partitions)

        for partition, offset in start_offsets.items():
            consumer.seek(partition, offset)

        # 3. Run the existing producer CLI.
        subprocess.run(
            [
                sys.executable,
                "-m",
                "producer",
                "--mode", "kafka",
                "--bootstrap-servers", BOOTSTRAP_SERVERS,
                "--topic", TOPIC,
                "--rate", str(TARGET_RATE),
                "--max-events", str(EVENT_COUNT),
            ],
            check=True,
            timeout=120,
        )

        # 4. Verify the number of published records.
        end_offsets = consumer.end_offsets(topic_partitions)

        published_count = sum(
            end_offsets[partition] - start_offsets[partition]
            for partition in topic_partitions
        )

        self.assertEqual(published_count, EVENT_COUNT)

        # 5. Read only the newly published records.
        records = []
        deadline = time.monotonic() + 30

        while (
                len(records) < EVENT_COUNT
                and time.monotonic() < deadline
        ):
            batches = consumer.poll(
                timeout_ms=1000,
                max_records=500,
            )

            for partition, messages in batches.items():
                records.extend(
                    message for message in messages
                    if start_offsets[partition]
                    <= message.offset
                    < end_offsets[partition]
                )

        self.assertEqual(len(records), EVENT_COUNT)

        events = [record.value for record in records]

        # 6. Reuse the existing US-02 JSON validator.
        with TemporaryDirectory() as directory:
            path = Path(directory) / "events.jsonl"

            with path.open("w", encoding="utf-8") as file:
                for event in events:
                    file.write(json.dumps(event) + "\n")

            validate(path, EVENT_COUNT)

        # 7. Verify Kafka keys and timestamps.
        for record in records:
            self.assertEqual(
                record.key.decode("utf-8"),
                record.value["tx_id"],
            )

            self.assertEqual(record.timestamp_type, 0)

        # 8. Measure actual publication rate.
        timestamps = [record.timestamp for record in records]

        duration = (
                           max(timestamps) - min(timestamps)
                   ) / 1000

        self.assertGreater(duration, 0)

        observed_rate = (EVENT_COUNT - 1) / duration

        # 9. Identify duplicates.
        pairs = Counter(
            (event["tx_id"], event["status"])
            for event in events
        )

        duplicate_count = sum(
            count - 1 for count in pairs.values()
        )

        duplicate_ratio = duplicate_count / EVENT_COUNT

        # 10. Measure lateness on unique events.
        unique_records = {}

        for record in sorted(
                records, key=lambda item: item.timestamp
        ):
            event = record.value

            pair = (event["tx_id"], event["status"])

            unique_records.setdefault(pair, record)

        delays = [
            record.timestamp / 1000
            - datetime.fromisoformat(
                record.value["event_time"].replace("Z", "+00:00")
            ).timestamp()
            for record in unique_records.values()
        ]

        late_count = sum(delay >= 2 for delay in delays)
        late_ratio = late_count / len(unique_records)

        # 11. Display the validation report.
        partition_counts = Counter(
            record.partition for record in records
        )

        print("\n===== KAFKA INTEGRATION REPORT =====")
        print(f"Published: {published_count}")
        print(f"Consumed: {len(records)}")
        print(f"Duration: {duration:.2f} s")
        print(f"Target rate: {TARGET_RATE} events/s")
        print(f"Observed rate: {observed_rate:.2f} events/s")
        print(f"Unique events: {len(unique_records)}")
        print(f"Duplicates: {duplicate_count}")
        print(f"Duplicate ratio: {duplicate_ratio:.2%}")
        print(f"Late unique events: {late_count}")
        print(f"Late ratio: {late_ratio:.2%}")
        print(f"Maximum delay: {max(delays):.2f} s")
        print(f"Partitions: {dict(sorted(partition_counts.items()))}")

        # 12. Validate the expected results.
        self.assertEqual(duplicate_count, 20)

        self.assertGreaterEqual(observed_rate, 18)
        self.assertLessEqual(observed_rate, 22)

        self.assertGreaterEqual(late_ratio, 0.03)
        self.assertLessEqual(late_ratio, 0.07)

        self.assertEqual(set(partition_counts), {0, 1, 2})


if __name__ == "__main__":
    unittest.main(verbosity=2)