from __future__ import annotations

import pandas as pd

from equiflow.config import warehouse_partition_dir
from equiflow.warehouse import (
    get_connection,
    load_warehouse,
    register_lake_view,
    upsert_daily_summary,
)

SAMPLE_DF = pd.DataFrame(
    [
        {
            "ticker": "aapl.us",
            "exchange": "US",
            "date": "2023-01-03",
            "open": 128.223,
            "high": 128.834,
            "low": 122.211,
            "close": 123.097,
            "volume": 113915392,
        },
    ]
)


def _write_partition_directly(ds: str, exchange: str, df: pd.DataFrame) -> None:
    """Write a parquet partition without going through Spark, so warehouse
    unit tests don't need a JVM."""
    out_dir = warehouse_partition_dir(ds, exchange)
    out_dir.mkdir(parents=True, exist_ok=True)
    df.to_parquet(out_dir / "part.parquet", index=False)


def test_upsert_daily_summary_inserts_rows(isolated_data_dir):
    con = get_connection()
    try:
        count = upsert_daily_summary(con, SAMPLE_DF, "2023-01-03")
        assert count == 1
        result = con.execute("SELECT * FROM daily_summary WHERE date = '2023-01-03'").fetchdf()
        assert len(result) == 1
        assert result.iloc[0]["ticker"] == "aapl.us"
    finally:
        con.close()


def test_upsert_daily_summary_is_idempotent_delete_then_insert(isolated_data_dir):
    con = get_connection()
    try:
        upsert_daily_summary(con, SAMPLE_DF, "2023-01-03")
        upsert_daily_summary(con, SAMPLE_DF, "2023-01-03")  # rerun same date
        count = con.execute(
            "SELECT COUNT(*) FROM daily_summary WHERE date = '2023-01-03'"
        ).fetchone()[0]
        assert count == 1  # not 2 -- delete-then-insert, not append
    finally:
        con.close()


def test_upsert_daily_summary_scoped_to_its_own_date(isolated_data_dir):
    con = get_connection()
    try:
        upsert_daily_summary(con, SAMPLE_DF, "2023-01-03")
        other_day = SAMPLE_DF.copy()
        other_day["date"] = "2023-01-04"
        upsert_daily_summary(con, other_day, "2023-01-04")
        total = con.execute("SELECT COUNT(*) FROM daily_summary").fetchone()[0]
        assert total == 2  # both dates present, neither clobbered the other
    finally:
        con.close()


def test_register_lake_view_queries_partitions_in_place(isolated_data_dir):
    _write_partition_directly("2023-01-03", "US", SAMPLE_DF)
    con = get_connection()
    try:
        register_lake_view(con)
        result = con.execute("SELECT * FROM lake").fetchdf()
        assert len(result) == 1
        assert result.iloc[0]["exchange"] == "US"
    finally:
        con.close()


def test_register_lake_view_empty_lake_returns_no_rows(isolated_data_dir):
    con = get_connection()
    try:
        register_lake_view(con)
        result = con.execute("SELECT * FROM lake").fetchdf()
        assert len(result) == 0
    finally:
        con.close()


def test_load_warehouse_reads_all_exchange_partitions(isolated_data_dir):
    _write_partition_directly("2023-01-03", "US", SAMPLE_DF)
    uk_df = SAMPLE_DF.copy()
    uk_df["ticker"] = "vod.uk"
    uk_df["exchange"] = "UK"
    _write_partition_directly("2023-01-03", "UK", uk_df)

    count = load_warehouse("2023-01-03")
    assert count == 2
