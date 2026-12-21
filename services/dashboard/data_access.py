"""Bounded reads of the lake for the dashboard (ST-33-02).

Two sources, chosen by DASHBOARD_DATA_SOURCE:
* "fixtures" (default): local tables of fixtures/lake, generated if absent;
* "minio": bucket lake on MinIO (S3 API), credentials from
  MINIO_ROOT_USER / MINIO_ROOT_PASSWORD.

Gold KPI tables are Delta (deltalake / delta-rs); graph_analysis is
Parquet partitioned by anomaly_type (pyarrow + s3fs). No Spark needed.
Independent of Streamlit, so it is tested with pytest alone.
"""

import os
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.dataset as ds

from contracts import GRAPH_ANALYSIS, TableSpec, schema_mismatches


FIXTURES_ROOT = Path(__file__).resolve().parent / "fixtures" / "lake"


class DataNotAvailable(Exception):
    """The table does not exist yet (empty state, not an error)."""


class LakeError(Exception):
    """The lake cannot be read or a table breaks the contract."""


@dataclass(frozen=True)
class LakeConfig:
    source: str = "fixtures"
    root: str = str(FIXTURES_ROOT)
    s3_endpoint_url: str = "http://localhost:9000"
    access_key: str | None = None
    secret_key: str | None = None
    max_rows: int = 5000          # upper bound of every read
    kpi_hours: int = 6            # default history shown

    @classmethod
    def from_env(cls, env=None) -> "LakeConfig":
        env = os.environ if env is None else env
        source = env.get("DASHBOARD_DATA_SOURCE", "fixtures").lower()
        if source not in ("fixtures", "minio"):
            raise ValueError("DASHBOARD_DATA_SOURCE must be fixtures or minio")
        default_root = "s3://lake" if source == "minio" else str(FIXTURES_ROOT)
        return cls(
            source=source,
            root=env.get("DASHBOARD_LAKE_ROOT", default_root),
            s3_endpoint_url=env.get("S3_ENDPOINT_URL", "http://localhost:9000"),
            access_key=env.get("MINIO_ROOT_USER"),
            secret_key=env.get("MINIO_ROOT_PASSWORD"),
            max_rows=int(env.get("DASHBOARD_MAX_ROWS", "5000")),
            kpi_hours=int(env.get("DASHBOARD_KPI_HOURS", "6")),
        )

    @property
    def is_s3(self) -> bool:
        return self.root.startswith("s3://")


class LakeReader:

    def __init__(self, config: LakeConfig):
        self.config = config
        if config.source == "fixtures" and not config.is_s3 \
                and Path(config.root) == FIXTURES_ROOT \
                and not FIXTURES_ROOT.exists():
            from fixtures.generate import generate
            generate(FIXTURES_ROOT)

    # --- locations -----------------------------------------------------

    def uri(self, spec: TableSpec) -> str:
        return f"{self.config.root.rstrip('/')}/{spec.path}"

    def _storage_options(self) -> dict:
        if not self.config.is_s3:
            return {}
        return {
            "AWS_ENDPOINT_URL": self.config.s3_endpoint_url,
            "AWS_ACCESS_KEY_ID": self.config.access_key or "",
            "AWS_SECRET_ACCESS_KEY": self.config.secret_key or "",
            "AWS_REGION": "us-east-1",
            "AWS_ALLOW_HTTP": "true",
        }

    def _filesystem(self):
        if not self.config.is_s3:
            return None
        import s3fs

        return s3fs.S3FileSystem(
            key=self.config.access_key,
            secret=self.config.secret_key,
            client_kwargs={"endpoint_url": self.config.s3_endpoint_url},
        )

    # --- datasets ------------------------------------------------------

    def dataset(self, spec: TableSpec) -> ds.Dataset:
        """pyarrow dataset of a table, checked against the contract."""

        try:
            if spec.format == "delta":
                from deltalake import DeltaTable
                from deltalake.exceptions import TableNotFoundError

                try:
                    table = DeltaTable(
                        self.uri(spec), storage_options=self._storage_options()
                    )
                except TableNotFoundError as exc:
                    raise DataNotAvailable(spec.name) from exc
                dataset = table.to_pyarrow_dataset()
            else:
                filesystem = self._filesystem()
                path = self.uri(spec)
                if filesystem is not None:
                    path = path.removeprefix("s3://")
                    if not filesystem.exists(path):
                        raise DataNotAvailable(spec.name)
                elif not Path(path).exists():
                    raise DataNotAvailable(spec.name)
                dataset = ds.dataset(
                    path, format="parquet", partitioning="hive",
                    filesystem=filesystem,
                )
        except (DataNotAvailable, LakeError):
            raise
        except Exception as exc:  # network, credentials, corrupt log...
            raise LakeError(f"{spec.name}: {exc}") from exc

        problems = schema_mismatches(dataset.schema, spec.schema)
        if problems:
            raise LakeError(f"{spec.name} breaks the contract: {'; '.join(problems)}")
        return dataset

    def _read(self, spec: TableSpec, filter_=None) -> pa.Table:
        try:
            table = self.dataset(spec).to_table(
                columns=spec.schema.names, filter=filter_
            )
        except (DataNotAvailable, LakeError):
            raise
        except Exception as exc:
            raise LakeError(f"{spec.name}: {exc}") from exc
        if table.num_rows == 0:
            raise DataNotAvailable(spec.name)
        return table

    # --- public reads --------------------------------------------------

    def recent(self, spec: TableSpec, hours: int | None = None) -> pd.DataFrame:
        """Rows of the last `hours` before the most recent row, newest first,
        at most max_rows."""

        hours = hours or self.config.kpi_hours
        times = self._read_column(spec, spec.time_column)
        latest = pc.max(times).as_py()
        if latest is None:
            raise DataNotAvailable(spec.name)
        since = pa.scalar(latest - timedelta(hours=hours), type=times.type)

        table = self._read(spec, ds.field(spec.time_column) >= since)
        table = table.sort_by([(spec.time_column, "descending")])
        return self._to_pandas(table.slice(0, self.config.max_rows))

    def session_summary(self, spec: TableSpec, hours: int, top: int) -> tuple[dict, pd.DataFrame]:
        """Wallet sessions of the last `hours`, all of them (no max_rows):
        totals computed in Arrow, and the `top` sessions with the most events."""

        times = self._read_column(spec, spec.time_column)
        latest = pc.max(times).as_py()
        if latest is None:
            raise DataNotAvailable(spec.name)
        since = pa.scalar(latest - timedelta(hours=hours), type=times.type)
        table = self._read(spec, ds.field(spec.time_column) >= since)
        events = table.column("event_count")
        busiest = table.take(pc.select_k_unstable(
            table, k=min(top, table.num_rows),
            sort_keys=[("event_count", "descending"), ("total_mad", "descending")]))
        summary = {
            "sessions": table.num_rows,
            "events": pc.sum(events).as_py() or 0,
            "multi": pc.sum(pc.greater(events, 1).cast(pa.int64())).as_py() or 0,
        }
        return summary, self._to_pandas(busiest).sort_values(
            ["event_count", "total_mad"], ascending=False)

    def anomalies(self, anomaly_type: str | None = None) -> pd.DataFrame:
        """graph_analysis rows, highest score first, at most max_rows."""

        filter_ = None
        if anomaly_type is not None:
            filter_ = ds.field("anomaly_type") == anomaly_type
        table = self._read(GRAPH_ANALYSIS, filter_)
        table = table.sort_by([("score", "descending"), ("entity_id", "ascending")])
        return self._to_pandas(table.slice(0, self.config.max_rows))

    def _read_column(self, spec: TableSpec, column: str) -> pa.ChunkedArray:
        try:
            table = self.dataset(spec).to_table(columns=[column])
        except (DataNotAvailable, LakeError):
            raise
        except Exception as exc:
            raise LakeError(f"{spec.name}: {exc}") from exc
        if table.num_rows == 0:
            raise DataNotAvailable(spec.name)
        return table.column(column)

    @staticmethod
    def _to_pandas(table: pa.Table) -> pd.DataFrame:
        frame = table.to_pandas()
        # Decimals as floats for charts; values keep 2 decimals.
        for field in table.schema:
            if pa.types.is_decimal(field.type):
                frame[field.name] = frame[field.name].astype(float)
            if pa.types.is_dictionary(field.type):
                frame[field.name] = frame[field.name].astype(str)
        return frame
