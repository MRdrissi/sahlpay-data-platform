"""ST-19-03: Merchant enrichment for the streaming Silver layer.

Pipeline (input: output of validate_and_deduplicate, ST-19-02):
    LEFT JOIN broadcast(merchants) ON payee_id = merchant_id
    -> merchant_name, merchant_category
    -> amount_band (add_amount_band_native, US-11)
    -> event_date = to_date(event_time), in UTC
    -> columns of SILVER_CLEAN_SCHEMA, in order

Works on static and streaming DataFrames (stream-static join: the
stream is on the left side, the static reference on the right).

Reference contract: merchant_id is unique and not null, as in US-10.
A duplicated merchant_id would duplicate transactions; the function
does not silently deduplicate the reference.
"""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import TIMEZONE, TRANSACTION_SCHEMA
from spark.batch.us11_amount_band import add_amount_band_native
from spark.streaming.silver_contract import SILVER_CLEAN_SCHEMA


UTC_ALIASES = ("UTC", "Etc/UTC")


def enrich_transactions(
        transactions: DataFrame,
        merchants: DataFrame,
) -> DataFrame:
    """Add merchant columns, amount_band and event_date.

    P2P transactions and unknown merchants keep merchant columns null.
    Require a UTC session time zone so that event_date, used for
    partitioning, is the UTC date of event_time.
    """

    missing = [
        name for name in TRANSACTION_SCHEMA.fieldNames()
        if name not in transactions.columns
    ]
    if missing:
        raise ValueError(f"Missing columns: {', '.join(missing)}")

    time_zone = transactions.sparkSession.conf.get(
        "spark.sql.session.timeZone"
    )
    if time_zone not in UTC_ALIASES:
        raise ValueError(
            f"Session time zone must be {TIMEZONE} to compute "
            f"event_date, got {time_zone}."
        )

    reference = F.broadcast(
        merchants.select(
            "merchant_id",
            F.col("name").alias("merchant_name"),
            F.col("category").alias("merchant_category"),
        )
    )

    joined = (
        transactions
        .join(
            reference,
            transactions["payee_id"] == reference["merchant_id"],
            "left",
        )
        .drop("merchant_id")
    )

    enriched = add_amount_band_native(joined).withColumn(
        "event_date", F.to_date("event_time")
    )

    return enriched.select(*SILVER_CLEAN_SCHEMA.fieldNames())
