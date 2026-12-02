"""US-10: Distributed integration tests on Bronze history."""

import os
import unittest

from decimal import Decimal

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from dataframe_loader import (
    BRONZE_PATH,
    load_transactions,
    load_merchants,
)

import us07_rdd as rdd_api
import dataframe_analytics as df_api
import sql_analytics as sql_api
import merchant_analytics as merchant_api


SELECTED_VIEW = "sahlpay_selected"
MERCHANTS_VIEW = "sahlpay_merchants"

SCOPES = (
    ("ALL", {}, 50000),
    ("COMPLETED", {"status": "COMPLETED"}, 29209),
    (
        "P2M COMPLETED MARRAKECH",
        {
            "transaction_type": "P2M",
            "status": "COMPLETED",
            "city": "Marrakech",
        },
        1919,
    ),
)


class TestAnalyticsIntegration(unittest.TestCase):

    @classmethod
    def setUpClass(cls):
        cls.spark = (
            SparkSession.builder
            .appName("SahlPay-US10-Integration")
            .config(
                "spark.hadoop.fs.s3a.access.key",
                os.environ["MINIO_ROOT_USER"],
            )
            .config(
                "spark.hadoop.fs.s3a.secret.key",
                os.environ["MINIO_ROOT_PASSWORD"],
            )
            .getOrCreate()
        )

        cls.addClassCleanup(cls.spark.stop)
        cls.spark.sparkContext.setLogLevel("ERROR")

        cls.transactions_df = load_transactions(
            cls.spark
        ).cache()

        cls.transactions_rdd = (
            cls.spark.sparkContext
            .textFile(BRONZE_PATH)
            .map(rdd_api.decode_transaction)
            .cache()
        )

        cls.merchants = load_merchants(
            cls.spark
        ).cache()

        cls.enriched = (
            merchant_api.enrich_p2m_transactions(
                cls.transactions_df,
                cls.merchants,
            )
            .cache()
        )

        for data in (
                cls.transactions_df,
                cls.transactions_rdd,
                cls.merchants,
                cls.enriched,
        ):
            cls.addClassCleanup(data.unpersist)

        sql_api.register_transactions_view(
            cls.transactions_df
        )

        cls.merchants.createOrReplaceTempView(
            MERCHANTS_VIEW
        )

    def select_scope(self, criteria):
        selected_rdd = rdd_api.filter_transactions(
            self.transactions_rdd,
            **criteria,
        )

        selected_df = df_api.filter_transactions(
            self.transactions_df,
            **criteria,
        )

        selected_sql = sql_api.filter_transactions(
            self.spark,
            **criteria,
        )

        sql_api.register_transactions_view(
            selected_sql,
            SELECTED_VIEW,
        )

        return selected_rdd, selected_df, selected_sql

    @staticmethod
    def normalize_cities(dataframe):
        return {
            row.city: (
                row.event_count,
                row.total_mad,
                row.average_mad,
            )
            for row in dataframe.collect()
        }

    @staticmethod
    def normalize_merchants(dataframe):
        return [
            (row.payee_id, row.total_mad)
            for row in dataframe.collect()
        ]

    def test_01_bronze_inputs(self):
        master = self.spark.sparkContext.master

        df_count = self.transactions_df.count()
        rdd_count = self.transactions_rdd.count()
        merchant_count = self.merchants.count()

        distinct_merchants = (
            self.merchants
            .select("merchant_id")
            .where(F.col("merchant_id").isNotNull())
            .distinct()
            .count()
        )

        print("\n=== BRONZE INPUTS ===")
        print(f"Master: {master}")
        print(f"DataFrame events: {df_count}")
        print(f"RDD events: {rdd_count}")
        print(f"Merchants: {merchant_count}")
        print(f"Unique merchants: {distinct_merchants}")

        self.assertEqual(
            master,
            "spark://spark-master:7077",
        )

        self.assertEqual(df_count, 50000)
        self.assertEqual(rdd_count, df_count)
        self.assertEqual(merchant_count, 300)
        self.assertEqual(distinct_merchants, 300)

    def test_02_filter_equivalence(self):
        print("\n=== FILTER EQUIVALENCE ===")

        for name, criteria, expected in SCOPES:
            with self.subTest(scope=name):
                rdd, df, sql = self.select_scope(criteria)

                rdd_count = rdd.count()
                df_count = df.count()
                sql_count = sql.count()

                self.assertEqual(rdd_count, expected)
                self.assertEqual(df_count, rdd_count)
                self.assertEqual(sql_count, rdd_count)

                self.assertTrue(df.exceptAll(sql).isEmpty())
                self.assertTrue(sql.exceptAll(df).isEmpty())

                print(
                    f"{name}: "
                    f"RDD={rdd_count} | "
                    f"DF={df_count} | "
                    f"SQL={sql_count} | OK"
                )

    def test_03_city_aggregation_equivalence(self):
        print("\n=== CITY AGGREGATION EQUIVALENCE ===")

        for name, criteria, expected in SCOPES:
            with self.subTest(scope=name):
                rdd, df, _ = self.select_scope(criteria)

                rdd_result = dict(
                    rdd_api.summarize_by_city(rdd).collect()
                )

                df_result = self.normalize_cities(
                    df_api.summarize_by_city(df)
                )

                sql_result = self.normalize_cities(
                    sql_api.summarize_by_city(
                        self.spark,
                        SELECTED_VIEW,
                    )
                )

                self.assertEqual(df_result, rdd_result)
                self.assertEqual(sql_result, rdd_result)

                self.assertEqual(
                    sum(row[0] for row in df_result.values()),
                    expected,
                )

                if name == "P2M COMPLETED MARRAKECH":
                    self.assertEqual(
                        df_result,
                        {
                            "Marrakech": (
                                1919,
                                Decimal("4755142.96"),
                                Decimal("2477.93"),
                            ),
                        },
                    )

                print(f"\nScope: {name}")

                for city, metrics in sorted(df_result.items()):
                    count, total, average = metrics

                    print(
                        f"{city:<14} | "
                        f"{count:>6} | "
                        f"{total:>14.2f} | "
                        f"{average:>10.2f}"
                    )

                print("RDD = DataFrame = SQL: OK")

    def test_04_top_five_equivalence(self):
        print("\n=== TOP 5 MERCHANTS EQUIVALENCE ===")

        for name, criteria, _ in SCOPES:
            with self.subTest(scope=name):
                rdd, df, _ = self.select_scope(criteria)

                rdd_result = rdd_api.top_five_merchants(rdd)

                df_result = self.normalize_merchants(
                    df_api.top_five_merchants(df)
                )

                sql_result = self.normalize_merchants(
                    sql_api.top_five_merchants(
                        self.spark,
                        SELECTED_VIEW,
                    )
                )

                self.assertEqual(df_result, rdd_result)
                self.assertEqual(sql_result, rdd_result)

                if name == "ALL":
                    self.assertEqual(
                        df_result,
                        [
                            ("M-018", Decimal("218217.62")),
                            ("M-099", Decimal("212676.91")),
                            ("M-202", Decimal("210883.27")),
                            ("M-130", Decimal("205252.84")),
                            ("M-223", Decimal("204149.16")),
                        ],
                    )

                print(f"\nScope: {name}")

                for rank, (merchant, total) in enumerate(
                        df_result, start=1
                ):
                    print(f"{rank} | {merchant} | {total:.2f}")

                print("RDD = DataFrame = SQL: OK")

    def test_05_join_cardinality(self):
        payments = df_api.filter_transactions(
            self.transactions_df,
            transaction_type="P2M",
        )

        original_count = payments.count()
        enriched_count = self.enriched.count()

        unmatched_count = merchant_api.unmatched_payments(
            self.enriched
        ).count()

        matched_count = (
            self.enriched
            .filter(F.col("merchant_id").isNotNull())
            .count()
        )

        original_columns = payments.columns

        enriched_original = self.enriched.select(
            *original_columns
        )

        self.assertTrue(
            payments.exceptAll(enriched_original).isEmpty()
        )

        self.assertTrue(
            enriched_original.exceptAll(payments).isEmpty()
        )

        print("\n=== JOIN CARDINALITY ===")
        print(f"Original P2M events: {original_count}")
        print(f"Enriched P2M events: {enriched_count}")
        print(f"Matched: {matched_count}")
        print(f"Unmatched: {unmatched_count}")

        self.assertEqual(original_count, 32123)
        self.assertEqual(enriched_count, original_count)

        self.assertEqual(
            enriched_count,
            matched_count + unmatched_count,
            )

        self.assertEqual(unmatched_count, 0)

    def test_06_merchant_revenue_consistency(self):
        completed = df_api.filter_transactions(
            self.transactions_df,
            transaction_type="P2M",
            status="COMPLETED",
        )

        expected = completed.agg(
            F.count("*").alias("event_count"),
            F.sum("amount_mad").alias("total_mad"),
        ).first()

        by_category = merchant_api.summarize_revenue_by_category(
            self.enriched
        )

        by_city = merchant_api.summarize_revenue_by_city(
            self.enriched
        )

        # Independent SQL reference using an inner join.
        reference = """
            FROM sahlpay_transactions AS t
            INNER JOIN sahlpay_merchants AS m
                ON t.payee_id = m.merchant_id
            WHERE t.type = 'P2M'
              AND t.status = 'COMPLETED'
        """

        sql_category = self.spark.sql(
            """
            SELECT
                m.category AS merchant_category,
                COUNT(*) AS event_count,
                SUM(t.amount_mad) AS total_mad
            """
            + reference
            + " GROUP BY m.category"
        )

        sql_city = self.spark.sql(
            """
            SELECT
                m.city AS merchant_city,
                COUNT(*) AS event_count,
                SUM(t.amount_mad) AS total_mad
            """
            + reference
            + " GROUP BY m.city"
        )

        category_rows = by_category.collect()
        city_rows = by_city.collect()

        self.assertCountEqual(
            category_rows,
            sql_category.collect(),
        )

        self.assertCountEqual(
            city_rows,
            sql_city.collect(),
        )

        self.assertEqual(expected.event_count, 18560)

        print("\n=== MERCHANT REVENUE ===")
        print(f"Completed P2M events: {expected.event_count}")
        print(f"Total amount: {expected.total_mad:.2f} MAD")

        for dimension, rows in (
                ("CATEGORY", category_rows),
                ("CITY", city_rows),
        ):
            event_count = sum(row.event_count for row in rows)
            total_mad = sum(row.total_mad for row in rows)

            self.assertEqual(event_count, expected.event_count)
            self.assertEqual(total_mad, expected.total_mad)

            print(f"\nRevenue by {dimension}:")

            for row in rows:
                print(
                    f"{row[0]:<16} | "
                    f"{row.event_count:>6} | "
                    f"{row.total_mad:>14.2f}"
                )

        print("\nRevenue reconciliation: OK")


if __name__ == "__main__":
    unittest.main(verbosity=2)
