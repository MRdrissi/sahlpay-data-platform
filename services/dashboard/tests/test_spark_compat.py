"""ST-33-01 / ST-33-05: deltalake reads Delta tables written by Spark
(Delta 3.3.2) on MinIO. Opt-in, needs the infrastructure:

    SAHLPAY_RUN_MINIO_TESTS=1
    SAHLPAY_DASHBOARD_SPARK_ROOT=s3://lake/tests/dashboard/<run id>
    MINIO_ROOT_USER / MINIO_ROOT_PASSWORD (and S3_ENDPOINT_URL)

The tables are written first by spark/streaming/tests/test_dashboard_delta_compat.py.
"""

import os
from decimal import Decimal

import pytest

from contracts import KPI_CITY_10MIN, KPI_CITY_SLIDING, WALLET_SESSIONS
from data_access import LakeConfig, LakeReader


pytestmark = pytest.mark.skipif(
    os.environ.get("SAHLPAY_RUN_MINIO_TESTS") != "1",
    reason="needs MinIO and Spark-written tables (SAHLPAY_RUN_MINIO_TESTS=1)",
)


@pytest.fixture
def minio_reader():
    env = dict(os.environ, DASHBOARD_DATA_SOURCE="minio")
    env["DASHBOARD_LAKE_ROOT"] = os.environ["SAHLPAY_DASHBOARD_SPARK_ROOT"]
    return LakeReader(LakeConfig.from_env(env))


@pytest.mark.parametrize("spec", [KPI_CITY_10MIN, KPI_CITY_SLIDING, WALLET_SESSIONS],
                         ids=lambda spec: spec.name)
def test_spark_delta_table_respects_the_contract(minio_reader, spec):
    data = minio_reader.recent(spec, hours=24)
    assert list(data.columns) == spec.schema.names
    assert len(data) > 0


def test_spark_values_are_read_exactly(minio_reader):
    data = minio_reader.recent(KPI_CITY_10MIN, hours=24)
    fes = data[data["city"] == "Fes"].iloc[0]
    assert fes["total_mad"] == float(Decimal("80.50"))
    assert str(fes["window_start"]) == "2026-12-19 10:00:00+00:00"
    assert data["window_start"].dt.tz is not None
