"""ST-12-01: Transaction cleaning for the Silver layer."""

from functools import reduce

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


REQUIRED_STRING_FIELDS = (
    "tx_id",
    "type",
    "payer_wallet",
    "payee_id",
    "device_id",
    "city",
    "channel",
    "status",
)

ALLOWED_TYPES = ("P2P", "P2M")

ALLOWED_CHANNELS = ("APP", "USSD", "QR")

ALLOWED_STATUSES = (
    "INITIATED",
    "AUTHORIZED",
    "COMPLETED",
    "REJECTED",
    "REVERSED",
)

ALLOWED_CITIES = (
    "Casablanca",
    "Rabat",
    "Marrakech",
    "Tanger",
    "Fes",
    "Meknes",
    "Agadir",
    "Oujda",
    "Kenitra",
    "Tetouan",
)

DEDUPLICATION_KEY = ("tx_id", "status")


def filter_required_fields(df: DataFrame) -> DataFrame:
    """Remove records containing missing required fields."""

    conditions = [
        F.col(field).isNotNull()
        & F.col(field).rlike(r"\S")
        for field in REQUIRED_STRING_FIELDS
    ]

    conditions.extend([
        F.col("amount_mad").isNotNull(),
        F.col("event_time").isNotNull(),
    ])

    return df.filter(
        reduce(lambda left, right: left & right, conditions)
    )


def filter_business_values(df: DataFrame) -> DataFrame:
    """Remove records violating transaction business rules."""

    valid_payee = (
            (
                    (F.col("type") == "P2M")
                    & F.col("payee_id").startswith("M-")
            )
            |
            (
                    (F.col("type") == "P2P")
                    & F.col("payee_id").startswith("W-")
            )
    )

    return df.filter(
        F.col("type").isin(*ALLOWED_TYPES)
        & F.col("channel").isin(*ALLOWED_CHANNELS)
        & F.col("status").isin(*ALLOWED_STATUSES)
        & F.col("city").isin(*ALLOWED_CITIES)
        & (F.col("amount_mad") > 0)
        & valid_payee
    )


def deduplicate_transactions(df: DataFrame) -> DataFrame:
    """Keep one deterministic record per transaction/status pair."""

    window = (
        Window.partitionBy(*DEDUPLICATION_KEY)
        .orderBy(
            F.col("event_time").desc(),
            F.col("type").asc(),
            F.col("payer_wallet").asc(),
            F.col("payee_id").asc(),
            F.col("device_id").asc(),
            F.col("city").asc(),
            F.col("channel").asc(),
            F.col("amount_mad").asc(),
        )
    )

    return (
        df.withColumn(
            "_row_number",
            F.row_number().over(window),
        )
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def clean_transactions(
        df: DataFrame,
) -> tuple[DataFrame, dict[str, int]]:
    """Clean transactions and return removal metrics."""

    input_rows = df.count()

    required_valid = filter_required_fields(df)
    required_valid_rows = required_valid.count()

    business_valid = filter_business_values(required_valid)
    business_valid_rows = business_valid.count()

    cleaned = deduplicate_transactions(business_valid)
    output_rows = cleaned.count()

    metrics = {
        "input_rows": input_rows,
        "missing_required_rows": input_rows - required_valid_rows,
        "invalid_business_rows": (
                required_valid_rows - business_valid_rows
        ),
        "duplicates_removed": business_valid_rows - output_rows,
        "output_rows": output_rows,
        "total_removed": input_rows - output_rows,
    }

    return cleaned, metrics
