"""ST-23-02: build the SahlPay graph from the cleaned Silver batch."""

from pyspark.sql import DataFrame, functions as F

from graph.graphframes.graph_contract import (
    DEVICE, EDGE_AMOUNT_TYPE, EDGE_KEY, EDGE_SCHEMA, MERCHANT,
    MONEY_FLOW_STATUS, PAYS_MERCHANT, SILVER_SCHEMA, TRANSFERS_TO,
    USES_DEVICE, VERTEX_SCHEMA, WALLET, stable_vid,
)


def _check_input(df: DataFrame) -> None:
    """Check graph prerequisites without filtering or rewriting Silver."""
    if df.isStreaming:
        raise ValueError("build_graph requires a Silver batch DataFrame")

    fields = ("payer_wallet", "device_id", "payee_id", "type", "status",
              "amount_mad", "event_time")
    types = {field.name: field.dataType for field in df.schema}
    invalid = [name for name in fields if types.get(name) != SILVER_SCHEMA[name].dataType]
    if invalid:
        raise ValueError(f"Missing or incompatible Silver columns: {invalid}")

    valid_payee = (
        ((F.col("type") == "P2P") & F.col("payee_id").rlike("^W-.+"))
        | ((F.col("type") == "P2M") & F.col("payee_id").rlike("^M-.+"))
    )
    valid = (
        F.col("payer_wallet").rlike("^W-.+")
        & F.col("device_id").rlike("^D-.+")
        & valid_payee
        & F.col("status").isNotNull()
        & F.col("event_time").isNotNull()
        & F.col("amount_mad").isNotNull()
    )
    if not df.filter(~F.coalesce(valid, F.lit(False))).isEmpty():
        raise ValueError("Invalid Silver event: check IDs, type, status, amount and time")


def _build_vertices(df: DataFrame) -> DataFrame:
    # Include payees even when none of their financial flows completed.
    ids = df.select(
        F.explode(F.array("payer_wallet", "payee_id", "device_id")).alias("id")
    ).distinct()
    kind = (
        F.when(F.col("id").startswith("W-"), WALLET)
        .when(F.col("id").startswith("M-"), MERCHANT)
        .otherwise(DEVICE)
    )
    vertices = ids.select(
        "id", stable_vid("id").alias("vid"), kind.alias("vertex_type")
    )
    # Distinct business IDs must never collapse onto one GraphX vertex.
    conflicts = vertices.groupBy("vid").count().filter(
        F.col("vid").isNull() | (F.col("count") > 1)
    )
    if not conflicts.isEmpty():
        raise ValueError("Invalid GraphX vid: null value or hash collision")
    return vertices.select(*VERTEX_SCHEMA.fieldNames())


def _build_edges(df: DataFrame) -> DataFrame:
    devices = df.select(
        F.col("payer_wallet").alias("src"),
        F.col("device_id").alias("dst"),
        F.lit(USES_DEVICE).alias("relation"),
        F.lit(0).cast(SILVER_SCHEMA["amount_mad"].dataType).alias("amount_mad"),
        "event_time",
    )
    payments = df.filter(F.col("status") == MONEY_FLOW_STATUS).select(
        F.col("payer_wallet").alias("src"),
        F.col("payee_id").alias("dst"),
        F.when(F.col("type") == "P2P", TRANSFERS_TO)
        .otherwise(PAYS_MERCHANT).alias("relation"),
        "amount_mad", "event_time",
    )
    grouped = devices.unionByName(payments).groupBy(*EDGE_KEY).agg(
        F.count("*").alias("tx_count"),
        F.sum("amount_mad").cast(EDGE_AMOUNT_TYPE).alias("total_mad"),
        F.min("event_time").alias("first_seen"),
        F.max("event_time").alias("last_seen"),
    )
    # Both endpoints come from the ID set above. Use the same mapping
    # after aggregation to avoid two joins and repeated hashing per event.
    return (
        grouped.withColumn("src_vid", stable_vid("src"))
        .withColumn("dst_vid", stable_vid("dst"))
        .select(*EDGE_SCHEMA.fieldNames())
    )


def build_graph(silver_df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Return vertices and directed aggregated edges for a fixed Silver batch.

    Silver already contains one event per (tx_id, status). Check the input
    and vid uniqueness eagerly. The caller owns any caching and persistence.
    """
    _check_input(silver_df)
    return _build_vertices(silver_df), _build_edges(silver_df)
