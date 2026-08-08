"""DuckDB warehouse layer.

Two access patterns, deliberately kept separate:

1. **The lake, queried in place.** `read_parquet('data/warehouse/date=*/exchange=*/*.parquet',
   hive_partitioning=true)` -- DuckDB reads the Parquet files directly off
   disk with partition pruning, on every query. Nothing is copied or
   ingested into DuckDB's own storage. This is the primary access pattern
   and the one `scripts/make_report.py` benchmarks against a naive pandas
   full-scan.

2. **`daily_summary`, a small precomputed aggregate table.** One row per
   (date, exchange, ticker), actually stored inside `equiflow.duckdb`,
   upserted by `load_warehouse` via delete-then-insert keyed on partition
   date. This exists for fast dashboard-style point lookups on already-
   aggregated numbers -- it is NOT the primary way this project answers
   "give me a month of data across all exchanges" queries; the lake view is.
"""

from __future__ import annotations

import logging

import duckdb
import pandas as pd

from equiflow import config
from equiflow.config import WAREHOUSE_TABLE

logger = logging.getLogger(__name__)

CREATE_TABLE_SQL = f"""
CREATE TABLE IF NOT EXISTS {WAREHOUSE_TABLE} (
    date DATE,
    exchange VARCHAR,
    ticker VARCHAR,
    open DOUBLE,
    high DOUBLE,
    low DOUBLE,
    close DOUBLE,
    volume BIGINT,
    PRIMARY KEY (date, exchange, ticker)
)
"""

EMPTY_LAKE_VIEW_SQL = """
CREATE OR REPLACE VIEW lake AS
SELECT
    NULL::VARCHAR AS ticker, NULL::VARCHAR AS exchange, NULL::VARCHAR AS date,
    NULL::DOUBLE AS open, NULL::DOUBLE AS high, NULL::DOUBLE AS low,
    NULL::DOUBLE AS close, NULL::BIGINT AS volume
WHERE FALSE
"""


def get_connection(db_path=None) -> duckdb.DuckDBPyConnection:
    # Read config.DUCKDB_PATH (not a name imported at module load) so tests
    # that monkeypatch config.DUCKDB_PATH into a tmp_path actually take
    # effect here -- a bare `from equiflow.config import DUCKDB_PATH` would
    # bind the original path forever, before any test fixture runs.
    path = str(db_path) if db_path is not None else str(config.DUCKDB_PATH)
    config.DUCKDB_PATH.parent.mkdir(parents=True, exist_ok=True)
    con = duckdb.connect(path)
    con.execute(CREATE_TABLE_SQL)
    return con


def register_lake_view(con: duckdb.DuckDBPyConnection) -> None:
    """(Re)register the `lake` view over the Parquet lake, in place, with
    hive partition pruning enabled.

    Safe to call even if no partitions exist yet: DuckDB's read_parquet
    raises IOException at view-*creation* time (not lazily, at query time)
    when its glob matches zero files, so an empty lake gets an explicit
    empty-but-correctly-typed view instead of hitting that error.
    """
    lake_glob = str(config.WAREHOUSE_DIR / "date=*" / "exchange=*" / "*.parquet")
    if not any(config.WAREHOUSE_DIR.glob("date=*/exchange=*/*.parquet")):
        con.execute(EMPTY_LAKE_VIEW_SQL)
        return
    con.execute(
        f"CREATE OR REPLACE VIEW lake AS "
        f"SELECT * FROM read_parquet('{lake_glob}', hive_partitioning=true)"
    )


def upsert_daily_summary(con: duckdb.DuckDBPyConnection, df: pd.DataFrame, ds: str) -> int:
    """Delete-then-insert daily_summary rows for partition date `ds`.

    Idempotent by construction: rerunning the same (ds, df) any number of
    times leaves exactly one row per (date, exchange, ticker) for that date
    -- the DELETE always runs first, so a rerun never accumulates duplicates.
    """
    con.execute(f"DELETE FROM {WAREHOUSE_TABLE} WHERE date = ?", [ds])
    if not df.empty:
        insert_df = df[["date", "exchange", "ticker", "open", "high", "low", "close", "volume"]]
        con.register("insert_df_view", insert_df)
        con.execute(
            f"INSERT INTO {WAREHOUSE_TABLE} SELECT date::DATE, exchange, ticker, "
            f"open, high, low, close, volume FROM insert_df_view"
        )
        con.unregister("insert_df_view")
    count = con.execute(f"SELECT COUNT(*) FROM {WAREHOUSE_TABLE} WHERE date = ?", [ds]).fetchone()[
        0
    ]
    logger.info("upserted daily_summary ds=%s rows=%d", ds, count)
    return count


def load_warehouse(ds: str) -> int:
    """Read back every exchange's (ds, exchange) Parquet partition and
    upsert the union into daily_summary for that date, via a single
    delete-then-insert keyed on the partition date. This is the DAG's
    load_warehouse task body -- it runs once per ds, after transform has
    written all three exchanges' partitions for that date.
    """
    from equiflow.transform import read_partition

    frames = [read_partition(ds, exchange) for exchange in config.EXCHANGES]
    df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()

    con = get_connection()
    try:
        register_lake_view(con)
        return upsert_daily_summary(con, df, ds)
    finally:
        con.close()
