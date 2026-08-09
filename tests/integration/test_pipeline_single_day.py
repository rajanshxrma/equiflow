from __future__ import annotations

from equiflow.pipeline import run_pipeline
from equiflow.warehouse import get_connection, register_lake_view


def test_run_pipeline_single_day_end_to_end(isolated_data_dir, sample_fixture_date):
    summary = run_pipeline(sample_fixture_date)

    assert summary["ds"] == sample_fixture_date
    assert set(summary["extracted_paths"].keys()) == {"US", "UK", "DE"}
    assert set(summary["written_paths"].keys()) == {"US", "UK", "DE"}
    assert summary["warehouse_row_count"] >= 1

    con = get_connection()
    try:
        register_lake_view(con)
        lake_rows = con.execute("SELECT * FROM lake").fetchdf()
        assert len(lake_rows) == summary["warehouse_row_count"]
        assert set(lake_rows["date"].astype(str)) == {sample_fixture_date}
    finally:
        con.close()
