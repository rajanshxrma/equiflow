from __future__ import annotations

import pandas as pd
import pytest

from equiflow.config import TICKERS_BY_EXCHANGE
from equiflow.extract import (
    EquiflowExtractError,
    ensure_seed_cached,
    extract_exchange,
    slice_for_date,
    stooq_url,
)


def test_stooq_url_format():
    url = stooq_url("aapl.us", "2023-01-01", "2023-01-31")
    assert url == "https://stooq.com/q/d/l/?s=aapl.us&d1=20230101&d2=20230131&i=d"


def test_ensure_seed_cached_fixture_mode_finds_committed_file():
    path = ensure_seed_cached("aapl.us")
    assert path.exists()
    assert path.name == "aapl.us.csv"


def test_ensure_seed_cached_missing_fixture_raises():
    with pytest.raises(EquiflowExtractError):
        ensure_seed_cached("nonexistent.xx")


def test_slice_for_date_returns_one_row_with_correct_shape(sample_fixture_date):
    row = slice_for_date("aapl.us", sample_fixture_date)
    assert len(row) == 1
    assert list(row.columns) == [
        "ticker",
        "exchange",
        "date",
        "open",
        "high",
        "low",
        "close",
        "volume",
    ]
    assert row.iloc[0]["ticker"] == "aapl.us"
    assert row.iloc[0]["exchange"] == "US"
    assert row.iloc[0]["date"] == sample_fixture_date


def test_slice_for_date_missing_date_returns_empty():
    row = slice_for_date("aapl.us", "1999-01-01")
    assert row.empty


def test_extract_exchange_writes_all_tickers_for_us(isolated_data_dir, sample_fixture_date):
    path = extract_exchange(sample_fixture_date, "US")
    assert path.exists()
    df = pd.read_csv(path)
    assert set(df["ticker"]) == set(TICKERS_BY_EXCHANGE["US"])
    assert (df["exchange"] == "US").all()
    assert (df["date"] == sample_fixture_date).all()


def test_extract_exchange_overwrites_deterministically(isolated_data_dir, sample_fixture_date):
    path1 = extract_exchange(sample_fixture_date, "US")
    content1 = path1.read_text()
    path2 = extract_exchange(sample_fixture_date, "US")
    content2 = path2.read_text()
    assert content1 == content2
    assert path1 == path2
