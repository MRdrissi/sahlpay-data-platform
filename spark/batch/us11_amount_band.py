"""
ST-11-01 — Classification des montants avec une UDF Python.

Règles :
- micro    : amount_mad < 50
- standard : 50 <= amount_mad <= 2000
- eleve    : amount_mad > 2000
- NULL     : amount_band reste NULL
"""

from decimal import Decimal

from pyspark.sql import DataFrame
from pyspark.sql.functions import col, udf
from pyspark.sql.types import StringType


@udf(returnType=StringType())
def amount_band(amount_mad):
    """Classifie un montant en MAD."""

    if amount_mad is None:
        return None

    if amount_mad < Decimal("50.00"):
        return "micro"

    if amount_mad <= Decimal("2000.00"):
        return "standard"

    return "eleve"


def add_amount_band_udf(df: DataFrame) -> DataFrame:
    """Ajoute la colonne amount_band à un DataFrame."""

    return df.withColumn(
        "amount_band",
        amount_band(col("amount_mad"))
    )
