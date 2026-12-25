#!/usr/bin/env python3
"""Generate results/report.json from real, measured pipeline runs.

Four things, all actually measured against EQUIFLOW_DATA_SOURCE=live seed
data cached under data/raw/seed/ (never fixture/synthetic data):

1. GE row-count-failure rate by exchange over the real cached date range,
   cross-checked against data/../src/equiflow/holidays.py's real published
   exchange holiday calendars.
2. Full-backfill vs single-day-rerun timing (overwrite-by-partition means
   a single-date rerun costs ~backfill_total/num_days, not a full
   reprocess).
3. A partition-pruned DuckDB query (one month, all exchanges) timed
   against a naive full-scan pandas equivalent over the same lake.
4. Peak RSS of the Python driver process while PySpark's
   transform_partition runs (the Spark JVM is a separate process and isn't
   counted), measured via `/usr/bin/time -l` (macOS) around a real
   subprocess invocation -- never fabricated.

Run with real live data already cached:
    EQUIFLOW_DATA_SOURCE=live uv run python scripts/make_report.py
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

import pandas as pd  # noqa: E402

from equiflow.config import (  # noqa: E402
    EXCHANGES,
    RAW_SEED_DIR,
    RESULTS_DIR,
    TICKERS_BY_EXCHANGE,
    WAREHOUSE_DIR,
)
from equiflow.holidays import HOLIDAYS_BY_EXCHANGE  # noqa: E402


def _available_seed_range() -> tuple[str, str, list[str]]:
    """Inspect whatever seed CSVs are actually cached and return the real
    (min_date, max_date, tickers_with_data) intersection actually usable
    for a report -- never assumed, always read off disk."""
    tickers_present = []
    date_sets = []
    for exchange, tickers in TICKERS_BY_EXCHANGE.items():
        for t in tickers:
            path = RAW_SEED_DIR / f"{t}.csv"
            if path.exists():
                df = pd.read_csv(path)
                tickers_present.append(t)
                date_sets.append(set(df["Date"]))
    if not date_sets:
        raise SystemExit(
            "no live seed data cached under data/raw/seed/ -- run "
            "EQUIFLOW_DATA_SOURCE=live python scripts/fetch_live_range.py first"
        )
    common = set.intersection(*date_sets) if len(date_sets) > 1 else date_sets[0]
    return min(common), max(common), tickers_present


def _weekdays_in_range(start: str, end: str) -> list[str]:
    return [
        d.strftime("%Y-%m-%d")
        for d in pd.date_range(start, end, freq="B")  # business days (Mon-Fri)
    ]


def measure_ge_failure_holiday_breakdown(dates: list[str], exchanges_with_data: set) -> dict:
    """For each (ds, exchange), actually extract the batch (real
    pipeline stage) and check whether it's empty -- that's the exact
    condition GE's row-count>=1 expectation fails on. Cross-check every
    failure day against the real holiday calendar."""
    from equiflow.extract import extract_exchange

    breakdown = {}
    for exchange in exchanges_with_data:
        holiday_set = HOLIDAYS_BY_EXCHANGE.get(exchange, set())
        failures = []
        for ds in dates:
            path = extract_exchange(ds, exchange)
            df = pd.read_csv(path)
            if df.empty:
                failures.append(ds)

        explained = [d for d in failures if d in holiday_set]
        unexplained = [d for d in failures if d not in holiday_set]

        breakdown[exchange] = {
            "total_weekday_dates": len(dates),
            "ge_row_count_failures": len(failures),
            "failure_rate": round(len(failures) / len(dates), 4) if dates else 0.0,
            "failures_explained_by_known_holiday": len(explained),
            "failures_unexplained": unexplained,
            "explained_rate": round(len(explained) / len(failures), 4) if failures else None,
            "failure_dates": failures,
        }
    return breakdown


def measure_backfill_vs_rerun_timing(dates: list[str], exchanges_with_data: set) -> dict:
    """Time a real run_pipeline() backfill across `dates`.

    run_pipeline validate_raw fails closed by design (see pipeline.py's
    docstring, and test_fail_closed.py) -- it deliberately raises on a
    real market holiday's empty batch rather than writing a partition for
    a day with no data. That's correct, intentional behavior, exercised
    for real by measure_ge_failure_holiday_breakdown above. A *timing*
    benchmark can't include those dates (there's nothing to time -- they
    fail fast at validate, by design), so known-holiday dates are
    excluded here rather than routed around in the pipeline itself.
    """
    from equiflow.holidays import is_known_holiday
    from equiflow.pipeline import run_pipeline

    holiday_dates = {
        ds for ds in dates if any(is_known_holiday(exch, ds) for exch in exchanges_with_data)
    }
    timeable_dates = [ds for ds in dates if ds not in holiday_dates]

    if not timeable_dates:
        return {"note": "no non-holiday dates available"}

    t0 = time.time()
    for ds in timeable_dates:
        run_pipeline(ds)
    full_backfill_s = time.time() - t0

    rerun_ds = timeable_dates[len(timeable_dates) // 2]
    t0 = time.time()
    run_pipeline(rerun_ds)
    single_rerun_s = time.time() - t0

    return {
        "dates_run": len(timeable_dates),
        "dates_excluded_as_known_holidays": sorted(holiday_dates),
        "full_backfill_seconds": round(full_backfill_s, 3),
        "avg_seconds_per_date": round(full_backfill_s / len(timeable_dates), 4),
        "single_date_rerun_seconds": round(single_rerun_s, 3),
        "rerun_date": rerun_ds,
        "note": (
            "overwrite-by-partition means a single-date rerun costs about "
            "avg_seconds_per_date, not a full reprocess of the backfilled range. "
            "Known-holiday dates are excluded from this timing run because "
            "run_pipeline correctly fails closed on them by design (see "
            "ge_failure_holiday_breakdown above for that behavior measured directly)."
        ),
    }


def measure_query_benchmark(month_prefix: str) -> dict:
    import duckdb

    year, month = (int(x) for x in month_prefix.split("-"))
    month_start = f"{month_prefix}-01"
    # a real, valid exclusive upper bound (first day of the *next* month) --
    # not a "-32" lexicographic hack, which breaks the moment DuckDB infers
    # the partitioned `date` column as an actual DATE type (it does) and
    # tries to parse '2023-01-32' as a date literal rather than compare it
    # as a string.
    next_month_start = f"{year}-{month + 1:02d}-01" if month < 12 else f"{year + 1}-01-01"

    lake_glob = str(WAREHOUSE_DIR / "date=*" / "exchange=*" / "*.parquet")

    con = duckdb.connect()
    t0 = time.time()
    pruned_result = con.execute(f"""
        SELECT exchange, ticker, COUNT(*) AS n, AVG(close) AS avg_close
        FROM read_parquet('{lake_glob}', hive_partitioning=true)
        WHERE date >= '{month_start}' AND date < '{next_month_start}'
        GROUP BY exchange, ticker
        """).fetchdf()
    pruned_s = time.time() - t0

    t0 = time.time()
    all_files = list(WAREHOUSE_DIR.glob("date=*/exchange=*/*.parquet"))
    frames = [pd.read_parquet(f) for f in all_files]
    full_df = pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
    if not full_df.empty:
        full_df["date"] = full_df["date"].astype(str)
        full_df = full_df[(full_df["date"] >= month_start) & (full_df["date"] < next_month_start)]
        _ = full_df.groupby(["exchange", "ticker"])["close"].mean()
    full_scan_s = time.time() - t0

    return {
        "month_queried": month_prefix,
        "total_partition_files_on_disk": len(all_files),
        "duckdb_partition_pruned_seconds": round(pruned_s, 4),
        "pandas_full_scan_seconds": round(full_scan_s, 4),
        "speedup_x": round(full_scan_s / pruned_s, 2) if pruned_s > 0 else None,
        "pruned_row_count": int(pruned_result["n"].sum()) if not pruned_result.empty else 0,
    }


def measure_spark_peak_rss(ds: str) -> dict:
    """Actually measure the Python driver's peak RSS during
    transform_partition via a real subprocess, using /usr/bin/time -l
    (macOS/BSD) or GNU time -v (Linux, e.g. CI runners) -- never
    fabricated. The Spark JVM is a child process and isn't counted."""
    project_root = Path(__file__).resolve().parents[1]
    cmd_py = (
        "import sys; sys.path.insert(0, 'src'); "
        "from equiflow.config import raw_partition_path; "
        "from equiflow.transform import transform_partitions; "
        "import pandas as pd; "
        f"dfs = {{e: pd.read_csv(raw_partition_path('{ds}', e), dtype={{'date': str}}) "
        f"for e in {list(EXCHANGES)!r}}}; "
        f"transform_partitions(dfs, '{ds}')"
    )

    # sys.executable, not a bare "python3": this must be the same
    # interpreter/venv make_report.py itself is running under, or the
    # subprocess won't have pandas/pyspark installed.
    if sys.platform == "darwin":
        cmd = ["/usr/bin/time", "-l", sys.executable, "-c", cmd_py]
    else:
        cmd = ["/usr/bin/time", "-v", sys.executable, "-c", cmd_py]

    t0 = time.time()
    proc = subprocess.run(cmd, cwd=project_root, capture_output=True, text=True)
    elapsed = time.time() - t0

    stderr = proc.stderr
    if proc.returncode != 0:
        # Don't report a peak_rss number alongside a failed measurement --
        # a subprocess crash before Spark even starts can still print a
        # small, misleadingly-real-looking RSS line from /usr/bin/time.
        print(f"  WARNING: spark RSS measurement subprocess failed (rc={proc.returncode})")
        print(f"  stderr tail:\n{stderr[-2000:]}")
        return {
            "ds_measured": ds,
            "wall_seconds": round(elapsed, 3),
            "peak_rss_mb": None,
            "returncode": proc.returncode,
            "error": stderr[-500:],
            "measurement_method": (
                "/usr/bin/time -l" if sys.platform == "darwin" else "/usr/bin/time -v"
            ),
        }

    peak_rss_kb = None
    if sys.platform == "darwin":
        for line in stderr.splitlines():
            if "maximum resident set size" in line:
                peak_rss_kb = int(line.split()[0]) // 1024  # bytes -> KB on macOS
    else:
        for line in stderr.splitlines():
            if "Maximum resident set size" in line:
                peak_rss_kb = int(line.strip().split()[-1])  # already KB on Linux

    return {
        "ds_measured": ds,
        "wall_seconds": round(elapsed, 3),
        "peak_rss_mb": round(peak_rss_kb / 1024, 1) if peak_rss_kb else None,
        "returncode": proc.returncode,
        "measurement_method": (
            "/usr/bin/time -l" if sys.platform == "darwin" else "/usr/bin/time -v"
        ),
    }


def main(out_path: str | None = None):
    RESULTS_DIR.mkdir(parents=True, exist_ok=True)
    out_path = out_path or str(RESULTS_DIR / "report.json")

    os.environ["EQUIFLOW_DATA_SOURCE"] = "live"

    start, end, tickers_present = _available_seed_range()
    exchanges_with_data = {
        exch for exch, tks in TICKERS_BY_EXCHANGE.items() if all(t in tickers_present for t in tks)
    }
    dates = _weekdays_in_range(start, end)

    print(f"real seed data range: {start}..{end}, tickers: {tickers_present}")
    print(f"exchanges with complete ticker coverage: {sorted(exchanges_with_data)}")
    print(f"weekday dates in range: {len(dates)}")

    report = {
        "generated_at": pd.Timestamp.utcnow().isoformat(),
        "data_source": "live",
        "data_range": {"start": start, "end": end},
        "tickers_with_real_data": tickers_present,
        "exchanges_with_complete_coverage": sorted(exchanges_with_data),
        "weekday_dates_in_range": len(dates),
    }

    print("measuring GE failure / holiday breakdown (running real extract per date)...")
    report["ge_failure_holiday_breakdown"] = measure_ge_failure_holiday_breakdown(
        dates, exchanges_with_data
    )

    print("measuring full-backfill vs single-date-rerun timing (running real pipeline)...")
    report["backfill_timing"] = measure_backfill_vs_rerun_timing(dates, exchanges_with_data)

    month_prefix = dates[len(dates) // 2][:7] if dates else "2023-06"
    print(f"measuring duckdb-pruned vs pandas-full-scan query timing ({month_prefix})...")
    report["query_benchmark"] = measure_query_benchmark(month_prefix)

    if dates:
        print("measuring pyspark transform peak RSS...")
        report["spark_peak_rss"] = measure_spark_peak_rss(dates[0])

    with open(out_path, "w") as f:
        json.dump(report, f, indent=2)
    print(f"wrote {out_path}")


if __name__ == "__main__":
    main()
