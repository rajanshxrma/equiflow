"""In-code, pandas-backed Great Expectations validation of one day's raw batch.

Deliberate scope choice: this uses GE's `pandas.PandasDataset` /
`ExpectationSuite` API directly, in code, against an in-memory DataFrame —
NOT the full `great_expectations init` project scaffold (a `great_expectations/`
directory of YAML datasource configs, checkpoints, and a Data Docs site).
The full scaffold is the right call for a team standing up a shared,
long-lived validation project across many pipelines; for one pipeline's one
suite, checked into one repo, it's a lot of generated YAML to maintain for
no behavioral gain over building the same ExpectationSuite in nine lines of
Python. The actual expectation logic is identical either way.

On any failure this raises `EquiflowValidationError` with the full
per-expectation summary in the message — no silent logging, no swallowed
exception, no retry (validate_raw has retries=0 in the DAG: a real schema
or data-quality failure is not a transient error worth retrying).
"""

from __future__ import annotations

import logging

import great_expectations as ge
import pandas as pd

from equiflow.config import ALL_TICKERS, EXCHANGES

logger = logging.getLogger(__name__)

REQUIRED_COLUMNS = ["ticker", "exchange", "date", "open", "high", "low", "close", "volume"]


class EquiflowValidationError(RuntimeError):
    """Raised when the daily extracted batch fails the GE expectation suite."""


def _build_suite_and_validate(df: pd.DataFrame, ds: str) -> ge.dataset.PandasDataset:
    gdf = ge.from_pandas(df)

    # --- schema ---
    gdf.expect_table_columns_to_match_ordered_list(REQUIRED_COLUMNS)
    for col in REQUIRED_COLUMNS:
        gdf.expect_column_values_to_not_be_null(col)

    # --- price sanity ---
    for col in ("open", "high", "low", "close"):
        gdf.expect_column_values_to_be_between(col, min_value=0, strict_min=True)
    gdf.expect_column_values_to_be_between("volume", min_value=0)

    # --- OHLC internal consistency ---
    # expect_column_pair_values_A_to_be_greater_than_B(A, B, or_equal=True)
    # asserts A >= B row-wise -- GE's legacy PandasDataset API capitalizes
    # A/B in the method name itself, not a typo.
    gdf.expect_column_pair_values_A_to_be_greater_than_B("high", "open", or_equal=True)
    gdf.expect_column_pair_values_A_to_be_greater_than_B("high", "close", or_equal=True)
    gdf.expect_column_pair_values_A_to_be_greater_than_B("open", "low", or_equal=True)
    gdf.expect_column_pair_values_A_to_be_greater_than_B("close", "low", or_equal=True)

    # --- domain membership ---
    gdf.expect_column_values_to_be_in_set("exchange", list(EXCHANGES))
    gdf.expect_column_values_to_be_in_set("ticker", ALL_TICKERS)

    # --- vendor-staleness / wrong-day check ---
    # every row's date column must equal the ds this batch was extracted for.
    # This catches a vendor serving stale or off-by-one-day data silently.
    gdf.expect_column_values_to_be_in_set("date", [ds])

    # --- vendor-duplicate check ---
    gdf.expect_compound_columns_to_be_unique(["ticker", "exchange", "date"])

    # --- the one expectation that legitimately fails on real exchange
    # holidays: Stooq correctly returns zero rows for an exchange that was
    # closed on `ds`, and extract_exchange writes an empty partition file.
    # See README "Results" / "How It Works" for the measured, real breakdown
    # of how often this fires per exchange and why.
    gdf.expect_table_row_count_to_be_between(min_value=1)

    return gdf


def validate_batch(df: pd.DataFrame, ds: str, exchange: str) -> None:
    """Validate one exchange's daily batch. Raises EquiflowValidationError on any failure."""
    missing = [c for c in REQUIRED_COLUMNS if c not in df.columns]
    if missing:
        # GE's column-scoped expectations (not-null, between, etc.) assume
        # the column exists and raise a raw KeyError rather than a graceful
        # expectation failure if it doesn't -- so a missing-column schema
        # break is checked explicitly, up front, as its own real failure
        # mode rather than letting GE's internals leak a KeyError instead
        # of the intended EquiflowValidationError.
        message = (
            f"validation FAILED: ds={ds} exchange={exchange} rows={len(df)}\n"
            f"  - missing required columns: {missing} (expected {REQUIRED_COLUMNS})"
        )
        logger.error(message)
        raise EquiflowValidationError(message)

    gdf = _build_suite_and_validate(df, ds)
    result = gdf.validate(result_format="SUMMARY")

    if result["success"]:
        logger.info("validation passed: ds=%s exchange=%s rows=%d", ds, exchange, len(df))
        return

    failed = [r for r in result["results"] if not r["success"]]
    lines = [f"validation FAILED: ds={ds} exchange={exchange} rows={len(df)}"]
    for r in failed:
        exp_type = r["expectation_config"]["expectation_type"]
        kwargs = r["expectation_config"]["kwargs"]
        unexpected = r.get("result", {}).get("unexpected_list", [])
        lines.append(
            f"  - {exp_type} kwargs={kwargs!r} "
            f"unexpected_count={r.get('result', {}).get('unexpected_count')} "
            f"sample_unexpected={unexpected[:5]!r}"
        )
    message = "\n".join(lines)
    logger.error(message)
    raise EquiflowValidationError(message)
