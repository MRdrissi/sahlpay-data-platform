"""US-17: deterministic late-event scenario for the 10-minute watermark.

Single source of truth shared by the tests (file source)
and the Kafka demo (run_us17_late_events.py).

Windows of 5 minutes, watermark of 10 minutes:

  step 1  10:00, 10:02  max 10:02  watermark 09:52
  step 2  10:16         max 10:16  watermark 10:06 -> [10:00-10:05) final
  step 3  10:08 (late)  max 10:16  watermark 10:06 -> window open: kept
  step 4  10:03 (late)  max 10:16  watermark 10:06 -> window final: dropped
  step 5  10:31         max 10:31  watermark 10:21 -> [10:05) and [10:15) final
"""

import json

from dataclasses import dataclass
from decimal import Decimal

from pyspark.sql.streaming import StreamingQuery


SCENARIO_DATE = "2026-11-07"
CITY = "Rabat"
STATUS = "COMPLETED"
AMOUNT = "100.00"


@dataclass(frozen=True)
class Step:
    label: str
    events: tuple          # ((tx_id, "HH:MM"), ...)
    expected_watermark: str  # "HH:MM" after the step


STEPS = (
    Step(
        "1. Événements à l'heure",
        (("TX-9000000001", "10:00"), ("TX-9000000002", "10:02")),
        "09:52",
    ),
    Step(
        "2. Le temps avance : [10:00-10:05) est clôturée",
        (("TX-9000000003", "10:16"),),
        "10:06",
    ),
    Step(
        "3. Retard de 8 min : fenêtre ouverte, ACCEPTÉ",
        (("TX-9000000004", "10:08"),),
        "10:06",
    ),
    Step(
        "4. Retard de 13 min : fenêtre clôturée, IGNORÉ",
        (("TX-9000000005", "10:03"),),
        "10:06",
    ),
    Step(
        "5. Le temps avance : [10:05) et [10:15) sont clôturées",
        (("TX-9000000006", "10:31"),),
        "10:21",
    ),
)

# Windows emitted in append mode at the end: start -> event count.
# The dropped 10:03 event is NOT in [10:00); [10:30) is still open.
EXPECTED_WINDOWS = {"10:00": 2, "10:05": 1, "10:15": 1}
EXPECTED_DROPPED = 1


def make_event(tx_id: str, hhmm: str) -> dict:
    return {
        "tx_id": tx_id,
        "type": "P2M",
        "payer_wallet": "W-90001",
        "payee_id": "M-001",
        "device_id": "D-90001",
        "city": CITY,
        "channel": "APP",
        "status": STATUS,
        "amount_mad": float(AMOUNT),
        "event_time": f"{SCENARIO_DATE}T{hhmm}:00Z",
    }


def step_events(step: Step) -> list:
    return [make_event(tx_id, hhmm) for tx_id, hhmm in step.events]


def step_json_lines(step: Step) -> list:
    return [json.dumps(event) for event in step_events(step)]


def watermark_string(hhmm: str) -> str:
    """Format used by Spark in query.lastProgress."""

    return f"{SCENARIO_DATE}T{hhmm}:00.000Z"


def run_step(query: StreamingQuery) -> None:
    """Process the step, then one more batch.

    The watermark is updated at the end of a micro-batch;
    the following (possibly empty) batch applies it.
    """

    query.processAllAvailable()
    query.processAllAvailable()


def current_watermark(query: StreamingQuery) -> str:
    progress = query.lastProgress or {}
    return progress.get("eventTime", {}).get("watermark", "")


def dropped_rows(query: StreamingQuery) -> int:
    """Rows ignored because their window was already final."""

    return sum(
        operator.get("numRowsDroppedByWatermark", 0)
        for progress in query.recentProgress
        for operator in progress.get("stateOperators", [])
    )


def emitted_windows(rows) -> dict:
    """{window start "HH:MM": event_count} for the scenario city."""

    return {
        row["window_start"].strftime("%H:%M"): row["event_count"]
        for row in rows
        if row["city"] == CITY and row["status"] == STATUS
    }


def expected_totals() -> dict:
    return {
        start: Decimal(AMOUNT) * count
        for start, count in EXPECTED_WINDOWS.items()
    }
