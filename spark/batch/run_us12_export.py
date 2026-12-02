"""Run and validate the Bronze-to-Silver batch export."""

import argparse
import os

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from spark.batch.dataframe_loader import (
    BRONZE_PATH,
    load_transactions,
)
from spark.batch.us12_silver import build_silver_dataframe
from spark.batch.us12_export import (
    SILVER_PATH,
    write_silver_parquet,
)


def main():
    parser = argparse.ArgumentParser(
        description="Export Silver transactions to MinIO"
    )

    mode = parser.add_mutually_exclusive_group()

    mode.add_argument(
        "--overwrite-existing",
        action="store_true",
        help="Allow replacement of an existing Silver history",
    )

    mode.add_argument(
        "--validate-only",
        action="store_true",
        help="Validate existing Silver data without writing",
    )

    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("SahlPay-US12-Silver-Export")
        .config(
            "spark.hadoop.fs.s3a.access.key",
            os.environ["MINIO_ROOT_USER"],
        )
        .config(
            "spark.hadoop.fs.s3a.secret.key",
            os.environ["MINIO_ROOT_PASSWORD"],
        )
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    bronze = None
    silver = None
    persisted = None

    try:
        print("\n===== EXECUTION ENVIRONMENT =====")
        print("Spark version:", spark.version)
        print("Spark master:", spark.sparkContext.master)
        print("Application ID:", spark.sparkContext.applicationId)

        # Protect an existing Silver dataset.
        jvm = spark.sparkContext._jvm
        conf = spark.sparkContext._jsc.hadoopConfiguration()

        target = jvm.org.apache.hadoop.fs.Path(SILVER_PATH)
        fs = target.getFileSystem(conf)

        target_exists = fs.exists(target)

        print("Silver already exists:", target_exists)

        if args.validate_only and not target_exists:
            raise RuntimeError(
                "Silver does not exist. Nothing to validate."
            )

        if (
                target_exists
                and not args.overwrite_existing
                and not args.validate_only
        ):
            raise RuntimeError(
                "Silver already exists. "
                "Use --overwrite-existing to replace it "
                "or --validate-only to validate it."
            )

        # 1. Extract
        print("\n===== EXTRACT: BRONZE =====")
        print("Source:", BRONZE_PATH)

        bronze = load_transactions(spark).cache()

        # 2. Transform
        print("\n===== TRANSFORM: SILVER =====")

        silver, metrics = build_silver_dataframe(bronze)
        silver = silver.cache()

        expected_rows = silver.count()

        for name, value in metrics.items():
            print(f"{name}: {value}")

        if expected_rows == 0:
            raise RuntimeError(
                "Silver DataFrame is empty. Export aborted."
            )

        if expected_rows != metrics["output_rows"]:
            raise RuntimeError("Inconsistent cleaning metrics")

        expected_cities = {
            row.city
            for row in silver.select("city").distinct().collect()
        }

        print("Silver columns:", len(silver.columns))
        print("Expected partitions:", len(expected_cities))

        # 3. Load
        print("\n===== LOAD: PARQUET EXPORT =====")
        print("Destination:", SILVER_PATH)
        print("Partition column: city")

        if args.validate_only:
            print("Validation-only mode: write skipped")
        else:
            print("Write mode: overwrite")

            write_silver_parquet(silver)

            print("Parquet export completed")

        # 4. Read back the persisted data.
        print("\n===== READ-BACK VALIDATION =====")

        persisted = spark.read.parquet(SILVER_PATH)

        # Retrieve physical input files BEFORE caching.
        # Caching may replace the file relation in the
        # optimized Spark execution plan.
        files = persisted.inputFiles()

        persisted = persisted.cache()

        actual_rows = persisted.count()

        duplicate_pairs = (
            persisted.groupBy("tx_id", "status")
            .count()
            .filter(F.col("count") > 1)
            .count()
        )

        actual_cities = {
            row.city
            for row in persisted.select("city").distinct().collect()
        }

        # Verify physical Parquet files and partition paths.
        parquet_files = [
            path for path in files
            if path.endswith(".parquet")
        ]

        physical_partitions = {
            path.rsplit("/", 2)[-2]
            for path in parquet_files
        }

        expected_partitions = {
            f"city={city}"
            for city in expected_cities
        }

        print("Persisted rows:", actual_rows)
        print("Persisted columns:", len(persisted.columns))
        print("Duplicate pairs:", duplicate_pairs)
        print("Parquet files:", len(parquet_files))
        print("Physical partitions:", len(physical_partitions))

        if actual_rows != expected_rows:
            raise RuntimeError("Persisted row count mismatch")

        if duplicate_pairs != 0:
            raise RuntimeError("Duplicate keys found in Silver")

        if actual_cities != expected_cities:
            raise RuntimeError("City values mismatch")

        if not parquet_files:
            raise RuntimeError("No Parquet files found")

        if len(parquet_files) != len(files):
            raise RuntimeError("Unexpected non-Parquet data files")

        if physical_partitions != expected_partitions:
            raise RuntimeError("Physical partition mismatch")

        # Compare schemas by name and data type.
        expected_types = dict(silver.dtypes)
        actual_types = dict(persisted.dtypes)

        if expected_types != actual_types:
            raise RuntimeError("Persisted schema mismatch")

        # Parquet partition columns may be reordered.
        aligned = persisted.select(*silver.columns)

        missing_rows = silver.exceptAll(aligned).count()
        unexpected_rows = aligned.exceptAll(silver).count()

        print("Missing rows:", missing_rows)
        print("Unexpected rows:", unexpected_rows)

        if missing_rows or unexpected_rows:
            raise RuntimeError("Persisted content mismatch")

        print("\n===== CITY PARTITIONS =====")

        persisted.groupBy("city").count().orderBy("city").show(
            20, truncate=False
        )

        print("\n===== TRANSACTION TYPES =====")

        persisted.groupBy("type").count().orderBy("type").show()

        print("\n===== AMOUNT BAND DISTRIBUTION =====")

        persisted.groupBy("amount_band").count().orderBy(
            "amount_band"
        ).show()

        if args.validate_only:
            print("\n===== SILVER VALIDATION SUCCESS =====")
        else:
            print("\n===== SILVER EXPORT SUCCESS =====")

    finally:
        if persisted is not None:
            persisted.unpersist()

        if silver is not None:
            silver.unpersist()

        if bronze is not None:
            bronze.unpersist()

        spark.stop()


if __name__ == "__main__":
    main()
