"""ST-12-02: Build the cleaned and enriched Silver DataFrame."""

from pyspark.sql import DataFrame

from spark.batch.us12_cleaning import clean_transactions
from spark.batch.us11_amount_band import add_amount_band_native


def build_silver_dataframe(
        bronze_df: DataFrame,
) -> tuple[DataFrame, dict[str, int]]:
    """Build the Silver transaction DataFrame.

    Apply deterministic transaction cleaning and enrich
    the result with the native Spark amount classification.

    Return the enriched DataFrame and cleaning metrics.
    """
    cleaned_df, metrics = clean_transactions(bronze_df)

    silver_df = add_amount_band_native(cleaned_df)

    return silver_df, metrics
