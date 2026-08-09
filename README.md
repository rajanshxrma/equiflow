# equiflow

[![ci](https://github.com/rajanshxrma/equiflow/actions/workflows/ci.yml/badge.svg)](https://github.com/rajanshxrma/equiflow/actions/workflows/ci.yml)

A multi-exchange equities data pipeline -- Airflow orchestrating a per-exchange extract, a Great Expectations quality gate, a PySpark local-mode transform, and a DuckDB-queried Parquet lake -- built on real Stooq data across US, UK, and German exchanges, with a measured finding about exactly when and why the quality gate legitimately fails.

## Why This Exists

A buy-side data engineering team ingesting daily equities prices from a vendor doesn't get to assume the vendor always sends a clean, complete file. Markets close on different days in different countries, vendors go stale or duplicate rows, and a pipeline that can't tell "real holiday, zero rows expected" apart from "vendor sent garbage, stop the line" either pages someone every Christmas or -- worse -- silently loads corrupted data on the days it doesn't. `equiflow` builds that pipeline end to end on three real, distinct exchanges (US, UK, Germany) specifically so the holiday-vs-corruption distinction is a real, measured thing this project produces, not a hypothetical.

It also exists to demonstrate the actual daily shape of buy-side data engineering: orchestration (Airflow), a real quality gate that fails closed (Great Expectations), a distributed-shaped transform kept honestly small (PySpark local mode, with the local-mode caveats named rather than glossed over), and a lake queried in place rather than copied (DuckDB against partitioned Parquet) -- four pieces that are each individually simple, wired together the way a real pipeline actually is.

## Data

[Stooq](https://stooq.com)'s free historical-data service, covering 9 tickers across 3 real, distinct exchanges: US (`aapl.us`, `msft.us`, `jpm.us`), UK/LSE (`vod.uk`, `bp.uk`, `hsba.uk`), and DE/XETRA (`sap.de`, `sie.de`, `bas.de`).

**A real vendor finding from building this, stated plainly rather than hidden**: Stooq's `/q/d/l/` CSV export endpoint -- the literal endpoint this project was originally designed against -- returns a bare `Access denied` for unauthenticated/automated clients as of this build (verified independently via `curl`, `requests` with Stooq's own client-side proof-of-work challenge solved, and a real browser click on the page's own download link -- all three got the identical denial). Stooq's historical-data HTML page is still open behind that same one-time proof-of-work challenge and renders the identical OHLCV numbers in a real table; `src/equiflow/extract.py` solves that challenge once per session and parses the table instead. That page also enforces a real per-IP daily hit quota, hit live during this build.

**A second real vendor quirk, found and fixed while getting all 9 tickers' data**: after solving the proof-of-work challenge, Stooq's response for the actual data page is labeled `Content-Encoding: deflate`, but the body is raw RFC 1951 DEFLATE with no zlib/RFC 1950 header -- technically non-conformant (`Content-Encoding: deflate` should mean zlib-wrapped per RFC 2616), and something Python's own `requests`/`urllib3` stack doesn't recover from cleanly against this exact response: it was caught, live, stuck for 45+ seconds inside `urllib3`'s decompressor with the compressed bytes (only ~101KB) having already fully arrived off the wire in well under a second -- a decode-side stall, not a network one, confirmed with `faulthandler.dump_traceback_later()` mid-hang and by manually decompressing the captured raw bytes both ways (`zlib.decompressobj()` fails instantly with "incorrect header check"; `zlib.decompressobj(-zlib.MAX_WBITS)`, raw-deflate mode, succeeds instantly and reproduces the page byte-for-byte). The fix (`_new_live_session` in `extract.py`) requests `Accept-Encoding: identity`, sidestepping the ambiguous format entirely -- verified to return the identical page in well under a second, every time, across all 9 tickers.

That same investigation also settled an open question about this project's two originally-committed fixtures (`aapl.us.csv`, `msft.us.csv`): their `Open`/`High`/`Low`/`Close` columns show inconsistent decimal precision within the same column (e.g. `122.79`, `128.223`, `126.1` all in one file), which had been flagged as a possible synthetic-data fingerprint. It isn't one. Freshly-fetched live data -- for a ticker (`jpm.us`) that didn't exist as a fixture before this session -- shows the identical raggedness, and cross-checking the `aapl.us` fixture against Yahoo Finance's independent historical data for the same day shows *why*: Stooq applies a dividend back-adjustment to every OHLC field, uniformly, per day (Open/High/Low/Close in the fixture are all exactly ~98.42% of Yahoo's unadjusted values for 2023-01-03) -- multiplying clean penny-denominated prices by a non-round adjustment factor is what produces the ragged decimals. Both original fixtures are real.

Fetch strategy: each symbol's history is fetched in as few requests as the range needs (never one request per day), cached to disk, and every DAG run's extract task slices that day's row out of the cached file -- the DAG and CI never hit the network. A real frozen 15-to-16-trading-day (2023-01-03 to 2023-01-24; the UK and Germany exchanges got one more trading day than the US in this exact window because 2023-01-16, MLK Day, was a US-only closure) x 9-ticker sample is committed at `tests/fixtures/stooq_sample/` for CI/tests -- real Stooq rows, frozen for determinism, never synthetic. The same rows are also committed at `data/raw/seed/` for `EQUIFLOW_DATA_SOURCE=live` runs against cached-but-real data without hitting the network again.

## Quickstart

```bash
git clone https://github.com/rajanshxrma/equiflow.git
cd equiflow
uv sync --extra dev

# run the full pipeline for one date against the committed fixture data
uv run equiflow run --ds 2023-01-04

# or one stage at a time
uv run equiflow extract --ds 2023-01-04 --exchange US
uv run equiflow validate --ds 2023-01-04 --exchange US
uv run equiflow transform --ds 2023-01-04
uv run equiflow load --ds 2023-01-04

# a small backfill
uv run equiflow backfill --start 2023-01-03 --end 2023-01-13

uv run pytest
```

Real Airflow, in Docker (LocalExecutor -- postgres + webserver + scheduler, no Celery/Redis/worker container):

```bash
cd docker
docker compose up --build
# http://localhost:8080  (admin/admin)
```

To pull real live data instead of the committed fixture (see [Data](#data) for the vendor quota this runs into):

```bash
EQUIFLOW_DATA_SOURCE=live uv run python scripts/fetch_live_range.py --start 2023-01-01 --end 2023-12-31
EQUIFLOW_DATA_SOURCE=live uv run python scripts/make_report.py
```

## Results

All numbers below are read directly from the committed [`results/report.json`](results/report.json), generated by actually running `scripts/make_report.py` against the real, committed 9-ticker/16-weekday seed data (`EQUIFLOW_DATA_SOURCE=live`, `data/raw/seed/`) -- nothing here is hand-written.

- **Quality gate vs. real holidays**: across the 16 weekday dates in `2023-01-03`..`2023-01-24`, the row-count-\>=1 expectation failed exactly once -- `US`, `2023-01-16` -- and that one failure is 100% explained by `src/equiflow/holidays.py`'s real, independently-sourced NYSE calendar (Martin Luther King Jr. Day). `UK` and `DE` had zero failures in this window: no LSE or XETRA holiday happened to fall on a weekday in it. This is the central finding: the gate distinguishes a real market closure from real vendor garbage, with zero unexplained failures.
- **Backfill vs. single-date rerun timing**: a real 15-date backfill (the 16th, the MLK holiday, is correctly excluded -- `run_pipeline` fails closed on it by design, see How It Works) took 42.716s (2.848s/date average). A single-date rerun of one date in the middle of that range took 2.082s -- in line with the average, not the full 15-date total, confirming overwrite-by-partition makes a rerun cost one date, not a full reprocess.
- **DuckDB partition pruning vs. a naive pandas full scan**: querying one month (all 45 partition files on disk) took 0.0144s pruned via `read_parquet(..., hive_partitioning=true)` vs. 0.029s reading every partition into pandas and filtering after -- a 2.02x speedup. Stated honestly: at this data volume (16 dates x 3 exchanges) that's a small absolute gap and mostly demonstrates the mechanism; the gap widens with real backfill-scale partition counts, which this build's data volume doesn't exercise.
- **PySpark transform peak memory**: measured via a real `/usr/bin/time -l` subprocess around `transform_partition`, not estimated -- 95.4MB peak RSS, 7.862s wall time, comfortably inside the `spark.driver.memory=1g` budget set in `SPARK_CONF`.

## How It Works

**DAG** (`dags/equiflow_daily.py`, TaskFlow API, `@daily`, `catchup=True`, `start_date=2023-01-01`):

```
weekday_gate (ShortCircuitOperator, short-circuits Sat/Sun only)
  -> extract_us, extract_uk, extract_de (parallel, retries=2)
      -> validate_raw (Great Expectations, retries=0)
          -> transform_partition (PySpark local mode, one JVM for all 3 exchanges)
              -> load_warehouse (DuckDB delete-then-insert)
```

`weekday_gate` deliberately does NOT filter exchange-specific public holidays -- that's `validate_raw`'s job, and it's the real finding this project measures (see Results). Each extract task overwrites `data/raw/date={ds}/exchange={X}.csv` every run, deterministically, which is what makes a rerun idempotent from that stage on.

**Validation** (`src/equiflow/validate.py`) is an in-code, pandas-backed Great Expectations `ExpectationSuite` -- not the full `great_expectations init` project scaffold (a directory of generated YAML datasource configs and a Data Docs site). That scaffold is the right call for a team standing up a shared, long-lived validation project across many pipelines; for one pipeline's one suite it's a lot of generated YAML for no behavioral gain over building the same suite in code. The suite checks schema match, non-null columns, price positivity, volume non-negativity, OHLC internal consistency (high >= open/close, low <= open/close), exchange/ticker domain membership, `date == ds` (catches stale/wrong-day vendor data), compound-unique(ticker, exchange, date) (catches vendor duplicates), and row-count >= 1 -- the one expectation that legitimately fails on a real exchange holiday. On failure it logs GE's per-expectation summary, raises `EquiflowValidationError`, and the task fails with no retry and a full traceback -- no silent logging, no swallowed exception.

**Transform** (`src/equiflow/transform.py`) spins up an ephemeral PySpark JVM inside the Airflow task callable and tears it down when done -- no persistent spark-master/worker containers. Config, and why:

| Setting | Value | Why |
|---|---|---|
| `spark.master` | `local[2]` | 2 threads, not `local[*]` -- leaves headroom for Airflow's own containers running concurrently on the same laptop. |
| `spark.driver.memory` | `1g` | The only memory pool that matters in local mode -- see below. |
| `spark.driver.maxResultSize` | `512m` | Caps what a `collect()` can pull back; irrelevant at this data size, cheap insurance against a future accidental full-table collect. |
| `spark.sql.shuffle.partitions` | `4` | Spark's default (200) is sized for billions-of-rows shuffles; this dataset is dozens of rows per partition. |
| `spark.driver.host` | `127.0.0.1` | Avoids the well-known macOS local-mode hang where Spark tries to bind to a hostname the OS reports but that doesn't resolve locally. |

**A common point of confusion, stated explicitly**: in `local[N]` mode there is no separate executor process -- the driver *is* the executor, one JVM runs both. `spark.executor.memory` is a no-op here and isn't set, since setting it would imply a separate process exists to apply it to.

Every write is `mode("overwrite")` scoped to exactly `data/warehouse/date={ds}/exchange={X}/` -- delete-and-rewrite that one partition, never append, never a broader path.

**Warehouse** (`src/equiflow/warehouse.py`). The Parquet lake (`data/warehouse/date=YYYY-MM-DD/exchange={US,UK,DE}/part.parquet`, date-first to match the DAG's atomic per-date write unit) is queried IN PLACE via `read_parquet(..., hive_partitioning=true)` -- DuckDB never ingests or copies it. A small `daily_summary` table is a precomputed aggregate for fast point lookups, upserted via `DELETE FROM daily_summary WHERE date=ds; INSERT ...` -- not the primary access pattern for a "give me a month across all exchanges" query, the lake view is.

## Limitations & Roadmap

- **Stooq's free CSV export is gone; the free HTML page has a real daily quota.** See [Data](#data) for the full finding. This project's committed fixture and `results/report.json` reflect exactly what was obtainable within that quota during this build -- read the report's own `data_range` / `tickers_with_real_data` fields for the honest, current answer rather than assuming full 9-ticker/2-year coverage.
- **Great Expectations, in-code suite, not the full scaffold.** A deliberate scope choice (see How It Works) -- fine for one pipeline's one suite, the wrong call for a team standing up many.
- **No Celery/Redis/worker/triggerer in the Docker stack.** LocalExecutor fits this DAG's real task volume on a 16GB laptop; a production deployment with many concurrent DAGs would need to revisit that.
- **PySpark local mode only.** The transform is deliberately small (dozens of rows/partition) -- the point is exercising a real Spark session and its real local-mode caveats (see How It Works), not demonstrating cluster-scale throughput.
- **Holiday calendars are hardcoded** (`src/equiflow/holidays.py`) for the years this project's real data actually covers, sourced from each exchange's published calendar -- not a maintained, ever-green calendar library.

## Development

```bash
uv sync --extra dev --extra airflow
uv run ruff check src/ tests/ scripts/ dags/
uv run black --check src/ tests/ scripts/ dags/
uv run pytest
```

Three real test layers:
1. **Unit** (`tests/unit/`) -- extract, validate, transform (real PySpark, needs a JVM), warehouse query logic.
2. **Integration** (`tests/integration/`) -- idempotent single-date reruns, backfill-overlap deduplication, and fail-closed bad-data handling (5 hand-crafted malformed CSVs through the real `run_pipeline()`, asserting it raises AND that no Parquet partition is written).
3. **System** (`tests/system/`) -- the real DAG through `airflow dags test`, including a real weekend date to assert the short-circuit.

## License

MIT -- see [LICENSE](LICENSE).
