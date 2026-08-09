from __future__ import annotations

import pandas as pd
import pytest

from equiflow.config import warehouse_partition_dir
from equiflow.transform import read_partition, transform_partition, transform_partitions

pytestmark = pytest.mark.spark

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
        {
            "ticker": "msft.us",
            "exchange": "US",
            "date": "2023-01-03",
            "open": 239.155,
            "high": 241.781,
            "low": 233.566,
            "close": 235.711,
            "volume": 26162457,
        },
    ]
)


def test_transform_partition_writes_parquet(isolated_data_dir):
    out_dir = transform_partition(SAMPLE_DF, "2023-01-03", "US")
    assert out_dir.exists()
    assert out_dir == warehouse_partition_dir("2023-01-03", "US")
    files = list(out_dir.glob("*.parquet"))
    assert len(files) >= 1


def test_transform_partition_row_count_and_dtypes(isolated_data_dir):
    transform_partition(SAMPLE_DF, "2023-01-03", "US")
    df = read_partition("2023-01-03", "US")
    assert len(df) == 2
    assert set(df["ticker"]) == {"aapl.us", "msft.us"}
    assert df["volume"].dtype.kind in "iu"  # integer-like


def test_transform_partition_overwrite_scoped_to_partition(isolated_data_dir):
    transform_partition(SAMPLE_DF, "2023-01-03", "US")
    smaller = SAMPLE_DF.iloc[:1]
    transform_partition(smaller, "2023-01-03", "US")
    df = read_partition("2023-01-03", "US")
    assert len(df) == 1  # overwritten, not appended


def test_transform_partitions_all_exchanges_one_session(isolated_data_dir):
    dfs = {
        "US": SAMPLE_DF,
        "UK": pd.DataFrame(columns=SAMPLE_DF.columns),
        "DE": pd.DataFrame(columns=SAMPLE_DF.columns),
    }
    paths = transform_partitions(dfs, "2023-01-03")
    assert set(paths.keys()) == {"US", "UK", "DE"}
    for exchange, path in paths.items():
        assert path.exists()
