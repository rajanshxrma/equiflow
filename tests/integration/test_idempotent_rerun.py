from __future__ import annotations

from equiflow.pipeline import run_pipeline
from equiflow.transform import read_partition
from equiflow.warehouse import get_connection


def test_idempotent_rerun_same_parquet_row_count(isolated_data_dir, sample_fixture_date):
    run_pipeline(sample_fixture_date)
    first = {
        exchange: read_partition(sample_fixture_date, exchange) for exchange in ("US", "UK", "DE")
    }

    run_pipeline(sample_fixture_date)  # rerun the exact same date
    second = {
        exchange: read_partition(sample_fixture_date, exchange) for exchange in ("US", "UK", "DE")
    }

    for exchange in ("US", "UK", "DE"):
        assert len(first[exchange]) == len(second[exchange])
        # content-identical after sorting (Parquet row order isn't guaranteed)
        f = first[exchange].sort_values(list(first[exchange].columns)).reset_index(drop=True)
        s = second[exchange].sort_values(list(second[exchange].columns)).reset_index(drop=True)
        assert f.equals(s)


def test_idempotent_rerun_no_duplicate_warehouse_row(isolated_data_dir, sample_fixture_date):
    run_pipeline(sample_fixture_date)
    run_pipeline(sample_fixture_date)  # rerun

    con = get_connection()
    try:
        rows = con.execute(
            "SELECT ticker, exchange, date, COUNT(*) AS n FROM daily_summary "
            "GROUP BY ticker, exchange, date HAVING COUNT(*) > 1"
        ).fetchdf()
        assert len(rows) == 0
    finally:
        con.close()
