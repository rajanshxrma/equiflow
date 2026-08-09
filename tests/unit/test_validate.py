from __future__ import annotations

import pandas as pd
import pytest

from equiflow.config import FIXTURE_BAD_DATA_DIR
from equiflow.validate import EquiflowValidationError, validate_batch

GOOD_ROW = {
    "ticker": "aapl.us",
    "exchange": "US",
    "date": "2023-01-03",
    "open": 128.223,
    "high": 128.834,
    "low": 122.211,
    "close": 123.097,
    "volume": 113915392,
}


def _df(**overrides):
    row = {**GOOD_ROW, **overrides}
    return pd.DataFrame([row])


def test_valid_batch_passes():
    validate_batch(_df(), "2023-01-03", "US")  # should not raise


def test_negative_price_fails():
    df = pd.read_csv(FIXTURE_BAD_DATA_DIR / "negative_price.csv", dtype={"date": str})
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")


def test_null_close_fails():
    df = pd.read_csv(FIXTURE_BAD_DATA_DIR / "null_close.csv", dtype={"date": str})
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")


def test_duplicate_rows_fails():
    df = pd.read_csv(FIXTURE_BAD_DATA_DIR / "duplicate_rows.csv", dtype={"date": str})
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")


def test_wrong_date_fails():
    df = pd.read_csv(FIXTURE_BAD_DATA_DIR / "wrong_date.csv", dtype={"date": str})
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")


def test_empty_batch_fails_row_count_expectation():
    """The one expectation that legitimately fires on real exchange holidays."""
    df = pd.DataFrame(
        columns=["ticker", "exchange", "date", "open", "high", "low", "close", "volume"]
    )
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-02", "US")


def test_bad_exchange_fails():
    df = _df(exchange="FR")
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")


def test_bad_ticker_fails():
    df = _df(ticker="goog.us")
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")


def test_high_less_than_open_fails_ohlc_consistency():
    df = _df(high=100.0, open=128.223)
    with pytest.raises(EquiflowValidationError):
        validate_batch(df, "2023-01-03", "US")
