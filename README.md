# equiflow

Equiflow processes daily OHLCV prices from [Stooq](https://stooq.com) for nine US, UK and German equities. Airflow schedules the daily job, Great Expectations checks each exchange's input, and PySpark writes date/exchange Parquet partitions for DuckDB to query in place.

## Follow a US price to Parquet

From the repository root, with Python 3.11, Java 17 and `uv` available:

```bash
uv sync --extra dev
EQUIFLOW_DATA_SOURCE=fixture uv run equiflow run --ds 2023-01-04
```

The [AAPL fixture](tests/fixtures/stooq_sample/aapl.us.csv) has a close of `124.365` on January 4. Extraction slices that row and the two other US tickers into `data/raw/date=2023-01-04/exchange=US.csv`. The [quality gate](src/equiflow/validate.py) checks the date, schema, non-null fields, ticker and exchange membership, uniqueness, OHLC consistency, price and volume ranges, and minimum row count.

When all three exchanges pass, [Spark](src/equiflow/transform.py) casts columns to the warehouse schema and writes the US batch under `data/warehouse/date=2023-01-04/exchange=US/`. Query that batch with the same Hive partition layout used by the [warehouse view](src/equiflow/warehouse.py).

```bash
uv run python - <<'PY'
import duckdb

duckdb.sql("""
    SELECT ticker, close
    FROM read_parquet('data/warehouse/date=*/exchange=*/*.parquet', hive_partitioning=true)
    WHERE date = '2023-01-04' AND exchange = 'US' AND ticker = 'aapl.us'
""").show()
PY
```

Running the same day again overwrites the date/exchange partitions. The DuckDB `daily_summary` table also replaces that day's rows, keyed by date, exchange and ticker. The [rerun test](tests/integration/test_idempotent_rerun.py) checks that neither output accumulates duplicates.

## What happens on an exchange holiday?

The Airflow DAG fans out the three extracts, joins them at validation, then transforms and loads the day. Its weekday gate skips weekends. [DAG source](dags/equiflow_daily.py) On Monday, January 16, 2023, the US partition was empty for Martin Luther King Jr. Day, so the row-count check failed and the job halted before writing any of the day's Parquet partitions. The [report script](scripts/make_report.py) classifies that failure using the project's [2023–2024 exchange calendars](src/equiflow/holidays.py). The calendar lookup happens in reporting. The daily job fails closed on empty or invalid input. [Bad-data integration test](tests/integration/test_fail_closed.py)

Across the nine-ticker Stooq sample of January 3–24, the [recorded report](results/report.json) shows one explained US failure across 16 weekdays and zero UK/DE failures. The timing run omitted January 16 and completed 15 dates in 42.716 s. Rerunning January 12 took 2.082 s. The report's 45-partition query took 14.4 ms with DuckDB using a Hive date filter and 29 ms with a pandas full scan. The filter included every measured date, so the comparison cannot isolate a benefit from pruning. The local Spark transform took 7.862 s wall time. The 95.4 MB peak RSS recorded with it is the Python driver alone, without the Spark JVM. The report used the cached Stooq seed data and a single `local[2]` Spark JVM.

## Operate on local data

Use `extract --ds 2023-01-04 --exchange US` and `validate --ds 2023-01-04 --exchange US` under `uv run equiflow` to inspect one raw batch. For standalone `transform --ds 2023-01-04`, extract and validate **all three** exchanges first, then run `load --ds 2023-01-04` to update DuckDB. The direct backfill command visits every calendar date, so use a fixture range with rows for all exchanges on every date.

```bash
uv run equiflow backfill --start 2023-01-03 --end 2023-01-06
uv run pytest tests/unit tests/integration
uv sync --extra dev --extra airflow
uv run pytest tests/system
```

Start the [LocalExecutor stack](docker/docker-compose.yml) with `docker compose -f docker/docker-compose.yml up --build`. The local Airflow UI listens at `http://localhost:8080` with `admin/admin`. The daily DAG has catchup enabled from January 1, 2023. Dates outside the cached fixture fail the same minimum row-count check. On Linux, the bind-mounted `data/` directory needs to be writable by the Airflow container's UID 50000. CI tests the DAG with `airflow dags test` and checks formatting and lint. [CI configuration](.github/workflows/ci.yml)

The fixture mode uses the [frozen CSV sample](tests/fixtures/stooq_sample/). `EQUIFLOW_DATA_SOURCE=live` selects the [cached seed CSVs](data/raw/seed/) for daily runs and for `uv run python scripts/make_report.py`. In live mode, a missing cache file can trigger a fetch. The optional fetch script accepts `--start`, `--end` and `--tickers` and skips symbols that already have a cached file. [Fetch script](scripts/fetch_live_range.py) The build encountered a denied CSV export and a daily quota on Stooq's historical HTML endpoint. The [extractor](src/equiflow/extract.py) reads historical tables and requests identity encoding after encountering a malformed deflate response.

If this was useful to you, a star on the repo helps other people find it.

[MIT license](LICENSE)
