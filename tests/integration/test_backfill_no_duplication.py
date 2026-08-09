from __future__ import annotations

from equiflow.pipeline import backfill
from equiflow.warehouse import get_connection


def test_backfill_overlapping_rerun_no_duplication(isolated_data_dir):
    # 5-day range (all real weekdays in the fixture), then an overlapping
    # 3-day sub-range rerun. Deliberately avoids weekend dates here: direct
    # backfill() calls (unlike the DAG) don't run weekday_gate, and a
    # weekend date has zero real rows in the fixture -- that's a real GE
    # row-count failure, not a duplication bug, and would fail this test
    # for the wrong reason.
    backfill("2023-01-09", "2023-01-13")  # Mon..Fri
    backfill("2023-01-11", "2023-01-13")  # overlapping sub-range, Wed..Fri

    con = get_connection()
    try:
        total = con.execute("SELECT COUNT(*) FROM daily_summary").fetchone()[0]
        distinct = con.execute(
            "SELECT COUNT(*) FROM (SELECT DISTINCT ticker, exchange, date FROM daily_summary)"
        ).fetchone()[0]
        assert total == distinct
        assert total > 0
    finally:
        con.close()
