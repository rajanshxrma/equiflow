"""Central registry: tickers, exchanges, paths, and Spark config constants.

Everything that would otherwise be a magic string or a scattered constant
lives here so the DAG, the CLI, and the tests all agree on one source of
truth.
"""

from __future__ import annotations

from pathlib import Path

# ---------------------------------------------------------------------------
# Ticker / exchange registry
# ---------------------------------------------------------------------------
# 9 tickers across 3 real, distinct exchanges. Stooq symbols use its own
# suffix convention (".us", ".uk", ".de") — not ISO market codes.
EXCHANGES = ("US", "UK", "DE")

TICKERS_BY_EXCHANGE: dict[str, list[str]] = {
    "US": ["aapl.us", "msft.us", "jpm.us"],
    "UK": ["vod.uk", "bp.uk", "hsba.uk"],
    "DE": ["sap.de", "sie.de", "bas.de"],
}

ALL_TICKERS: list[str] = [t for tickers in TICKERS_BY_EXCHANGE.values() for t in tickers]

TICKER_TO_EXCHANGE: dict[str, str] = {
    t: exch for exch, tickers in TICKERS_BY_EXCHANGE.items() for t in tickers
}

# ---------------------------------------------------------------------------
# Date range for the historical seed / backfill window
# ---------------------------------------------------------------------------
SEED_START_DATE = "2023-01-01"
SEED_END_DATE = "2024-12-31"

# ---------------------------------------------------------------------------
# Paths
# ---------------------------------------------------------------------------
# PROJECT_ROOT resolves to the repo root regardless of cwd (src/equiflow/../..).
PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATA_DIR = PROJECT_ROOT / "data"
RAW_SEED_DIR = DATA_DIR / "raw" / "seed"
RAW_DIR = DATA_DIR / "raw"
WAREHOUSE_DIR = DATA_DIR / "warehouse"
DUCKDB_PATH = DATA_DIR / "equiflow.duckdb"
RESULTS_DIR = PROJECT_ROOT / "results"

FIXTURE_STOOQ_SAMPLE_DIR = PROJECT_ROOT / "tests" / "fixtures" / "stooq_sample"
FIXTURE_BAD_DATA_DIR = PROJECT_ROOT / "tests" / "fixtures" / "bad_data"


def raw_partition_path(ds: str, exchange: str) -> Path:
    """data/raw/date={ds}/exchange={exchange}.csv"""
    return RAW_DIR / f"date={ds}" / f"exchange={exchange}.csv"


def warehouse_partition_dir(ds: str, exchange: str) -> Path:
    """data/warehouse/date={ds}/exchange={exchange}/"""
    return WAREHOUSE_DIR / f"date={ds}" / f"exchange={exchange}"


# ---------------------------------------------------------------------------
# Stooq
# ---------------------------------------------------------------------------
STOOQ_URL_TEMPLATE = "https://stooq.com/q/d/l/?s={symbol}&d1={d1}&d2={d2}&i=d"

# Set EQUIFLOW_DATA_SOURCE=live to hit the network for the bulk seed fetch.
# Everything else (DAG runs, tests) reads the cached/fixture CSVs and never
# touches the network — see extract.py.
DATA_SOURCE_ENV_VAR = "EQUIFLOW_DATA_SOURCE"
DATA_SOURCE_LIVE = "live"
DATA_SOURCE_FIXTURE = "fixture"

EXPECTED_COLUMNS = ["Date", "Open", "High", "Low", "Close", "Volume"]

# ---------------------------------------------------------------------------
# PySpark local-mode config
# ---------------------------------------------------------------------------
# See README "How It Works" for the reasoning behind every one of these.
SPARK_CONF: dict[str, str] = {
    "spark.master": "local[2]",
    "spark.driver.memory": "1g",
    "spark.driver.maxResultSize": "512m",
    "spark.sql.shuffle.partitions": "4",
    "spark.driver.host": "127.0.0.1",
    "spark.ui.enabled": "false",
}

WAREHOUSE_TABLE = "daily_summary"
