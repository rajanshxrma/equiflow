"""run_pipeline(ds): the single orchestration function shared by the Airflow
DAG's task callables, the CLI, and the test suite.

Mirrors the DAG's real task graph:

    extract_us, extract_uk, extract_de   (parallel)
        -> validate_raw                  (GE, per exchange, fails closed)
            -> transform_partition       (one PySpark session, all exchanges)
                -> load_warehouse        (one DuckDB delete-then-insert)

`run_pipeline` runs it sequentially in-process (extract is fast enough that
parallelism doesn't matter outside Airflow's own task scheduling), and is
careful to validate ALL exchanges before transforming ANY of them --
exactly matching the DAG's fan-in at validate_raw, so a bad-data failure on
one exchange means transform_partition never runs for any exchange that
day, not just the failing one. This is what test_fail_closed checks.
"""

from __future__ import annotations

import logging

from equiflow.config import EXCHANGES
from equiflow.extract import (  # noqa: F401 (re-exported)
    TICKERS_BY_EXCHANGE,
    extract_exchange,
    slice_for_date,
)
from equiflow.validate import validate_batch
from equiflow.warehouse import load_warehouse

logger = logging.getLogger(__name__)


def _load_extracted_batch(ds: str, exchange: str):
    import pandas as pd

    from equiflow.config import raw_partition_path

    path = raw_partition_path(ds, exchange)
    if not path.exists():
        return pd.DataFrame(
            columns=["ticker", "exchange", "date", "open", "high", "low", "close", "volume"]
        )
    return pd.read_csv(path, dtype={"date": str, "ticker": str, "exchange": str})


def run_pipeline(ds: str) -> dict:
    """Run the full pipeline for one date. Returns a small summary dict.

    Raises EquiflowValidationError (from validate.py) if any exchange's
    batch fails validation -- and, critically, does so BEFORE calling
    transform_partitions for any exchange, so no Parquet partition is ever
    written for a date that failed validation.
    """
    logger.info("run_pipeline start ds=%s", ds)

    extracted_paths = {exchange: extract_exchange(ds, exchange) for exchange in EXCHANGES}

    dfs_by_exchange = {}
    for exchange in EXCHANGES:
        df = _load_extracted_batch(ds, exchange)
        validate_batch(df, ds, exchange)  # raises EquiflowValidationError on failure
        dfs_by_exchange[exchange] = df

    from equiflow.transform import transform_partitions

    written_paths = transform_partitions(dfs_by_exchange, ds)

    row_count = load_warehouse(ds)

    summary = {
        "ds": ds,
        "extracted_paths": {k: str(v) for k, v in extracted_paths.items()},
        "written_paths": {k: str(v) for k, v in written_paths.items()},
        "warehouse_row_count": row_count,
    }
    logger.info("run_pipeline done ds=%s summary=%s", ds, summary)
    return summary


def backfill(start_ds: str, end_ds: str) -> list[dict]:
    """Run the pipeline for every date in [start_ds, end_ds], inclusive.
    Used by scripts/fetch_live_range.py-adjacent backfill tooling and by
    tests. Does not filter weekends -- that's the DAG's weekday_gate's job;
    a direct backfill() call runs every calendar date given to it."""
    import pandas as pd

    results = []
    for ts in pd.date_range(start_ds, end_ds, freq="D"):
        ds = ts.strftime("%Y-%m-%d")
        results.append(run_pipeline(ds))
    return results
