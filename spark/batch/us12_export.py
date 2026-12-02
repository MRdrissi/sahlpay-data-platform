"""ST-12-03: Export Silver transactions as partitioned Parquet."""

from pyspark.sql import DataFrame


SILVER_PATH = "s3a://lake/silver/transactions_history/"


def write_silver_parquet(silver_df: DataFrame) -> None:
    """Replace the Silver transaction history with a full batch.

    Store transactions as Parquet files partitioned by city.
    Successful re-executions replace existing data instead
    of appending duplicate records.
    """

    (
        silver_df.write
        .mode("overwrite")
        .option("partitionOverwriteMode", "static")
        .partitionBy("city")
        .parquet(SILVER_PATH)
    )
