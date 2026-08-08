"""PySpark local-mode transform: normalize the validated raw batch and write
Parquet, overwriting exactly the partition it owns.

Ephemeral JVM per task, deliberately caged for a 16GB laptop running this
alongside Airflow's own postgres + webserver + scheduler containers:

  spark.master               local[2]    -- 2 threads, not local[*]. Leaves
                                             headroom for Airflow's own
                                             containers running concurrently;
                                             this dataset (dozens of rows per
                                             partition) has zero need for
                                             more parallelism than that.
  spark.driver.memory         1g         -- this is the ONLY memory pool
                                             that matters in local mode (see
                                             below).
  spark.driver.maxResultSize  512m       -- caps what a collect()/toPandas()
                                             can pull back to the driver;
                                             irrelevant at this data size but
                                             cheap insurance against a future
                                             accidental full-table collect.
  spark.sql.shuffle.partitions 4         -- Spark's default (200) is sized
                                             for billions-of-rows shuffles.
                                             This dataset is dozens of rows
                                             per partition; 200 tiny output
                                             files per shuffle would be pure
                                             overhead. 4 matches the actual
                                             scale.
  spark.driver.host           127.0.0.1  -- pins Spark's driver RPC endpoint
                                             to loopback. Without this, local
                                             mode on macOS can try to bind to
                                             whatever hostname the OS reports
                                             for this machine, which often
                                             doesn't resolve locally and
                                             hangs SparkContext startup for
                                             minutes -- a well-known macOS
                                             local-mode footgun.

**A common point of confusion, stated explicitly**: in `local[N]` mode there
is no separate executor JVM process. The driver *is* the executor -- one JVM
runs both. `spark.executor.memory` is therefore a no-op here; it's not set
in this config because setting it would imply a separate process exists to
apply it to. All memory pressure in local mode comes from `spark.driver.memory`.
"""

from __future__ import annotations

import logging
import shutil
from pathlib import Path

import pandas as pd

from equiflow.config import SPARK_CONF, warehouse_partition_dir

logger = logging.getLogger(__name__)

SCHEMA_COLUMNS = ["ticker", "exchange", "date", "open", "high", "low", "close", "volume"]


def _build_spark_session():
    from pyspark.sql import SparkSession

    builder = SparkSession.builder.appName("equiflow-transform")
    for key, value in SPARK_CONF.items():
        builder = builder.config(key, value)
    return builder.getOrCreate()


def _spark_schema():
    from pyspark.sql.types import DoubleType, LongType, StringType, StructField, StructType

    return StructType(
        [
            StructField("ticker", StringType(), True),
            StructField("exchange", StringType(), True),
            StructField("date", StringType(), True),
            StructField("open", DoubleType(), True),
            StructField("high", DoubleType(), True),
            StructField("low", DoubleType(), True),
            StructField("close", DoubleType(), True),
            StructField("volume", LongType(), True),
        ]
    )


def _write_partition(spark, df: pd.DataFrame, ds: str, exchange: str) -> Path:
    out_dir = warehouse_partition_dir(ds, exchange)

    # An explicit schema is required, not optional: Spark's
    # createDataFrame(pandas_df) infers a schema from the data itself, and
    # can't do that from zero rows (PySparkValueError:
    # CANNOT_INFER_EMPTY_SCHEMA) -- and a real exchange-holiday day
    # genuinely produces an empty, already-GE-validated batch here. This
    # is exactly the kind of edge case the empty-partition path needs to
    # survive, not an unlikely corner.
    typed = df[SCHEMA_COLUMNS].astype(
        {
            "ticker": "string",
            "exchange": "string",
            "date": "string",
            "open": "float64",
            "high": "float64",
            "low": "float64",
            "close": "float64",
            "volume": "int64",
        }
    )
    sdf = spark.createDataFrame(typed, schema=_spark_schema())

    # scoped overwrite: this partition directory only, never a broader path
    out_dir.parent.mkdir(parents=True, exist_ok=True)
    if out_dir.exists():
        shutil.rmtree(out_dir)

    row_count = sdf.count()
    if row_count > 0:
        sdf.coalesce(1).write.mode("overwrite").parquet(str(out_dir))
    else:
        # a real exchange-holiday day: 0 rows. Still materialize an empty
        # partition directory with the right schema so downstream hive
        # partition discovery and read_parquet globs stay well-defined,
        # rather than silently having no directory for that (ds, exchange).
        out_dir.mkdir(parents=True, exist_ok=True)
        sdf.coalesce(1).write.mode("overwrite").parquet(str(out_dir))

    logger.info("transformed ds=%s exchange=%s rows=%d -> %s", ds, exchange, row_count, out_dir)
    return out_dir


def transform_partition(df: pd.DataFrame, ds: str, exchange: str) -> Path:
    """Normalize a single exchange's validated batch and write it as the
    Parquet partition for (ds, exchange), overwriting whatever was there
    before. Spins up and tears down its own ephemeral Spark session --
    convenient for tests and the CLI's single-exchange `transform` command.
    The DAG task itself calls `transform_partitions` (plural) below so one
    Airflow task run only spins up one JVM for all three exchanges.
    """
    spark = _build_spark_session()
    try:
        return _write_partition(spark, df, ds, exchange)
    finally:
        spark.stop()


def transform_partitions(dfs_by_exchange: dict[str, pd.DataFrame], ds: str) -> dict[str, Path]:
    """Transform every exchange's batch for `ds` inside ONE ephemeral Spark
    session -- this is the actual DAG task body: one JVM per Airflow task
    run, not one per exchange.
    """
    spark = _build_spark_session()
    try:
        return {
            exchange: _write_partition(spark, df, ds, exchange)
            for exchange, df in dfs_by_exchange.items()
        }
    finally:
        spark.stop()


def read_partition(ds: str, exchange: str) -> pd.DataFrame:
    """Read back a written partition (used by tests and warehouse loading)."""
    out_dir = warehouse_partition_dir(ds, exchange)
    if not out_dir.exists():
        return pd.DataFrame(columns=SCHEMA_COLUMNS)
    return pd.read_parquet(out_dir)
