#!/usr/bin/env python3
"""Real, local, live Stooq pull across all 9 tickers for a date range.

NOT run in CI -- this hits the real network. Run it yourself:

    EQUIFLOW_DATA_SOURCE=live uv run python scripts/fetch_live_range.py \
        --start 2023-01-01 --end 2023-12-31

Writes data/raw/seed/{symbol}.csv per ticker (used by extract.py's
"live" mode from then on -- see its module docstring for exactly which
Stooq page this fetches from and why, and for the real per-IP daily hit
quota this project ran into while building the committed fixture and
results/report.json).

**Budget your requests.** One (ticker, ~55-day window) pair is one
request. A full year is ~7 windows/ticker; a full 2-year range is ~13-14.
Across 9 tickers that's well over 100 requests for a 2-year pull -- real
risk of hitting Stooq's daily quota mid-run. This script fetches tickers
one at a time and stops cleanly (raising EquiflowExtractError, whatever
tickers it already wrote stay written) the moment the quota is hit, so a
2-year, 9-ticker pull is realistically a multi-day operation: run it,
let it fail partway when the quota trips, rerun tomorrow -- `extract.py`
only fetches a symbol that isn't already cached, so reruns pick up where
they left off for free.
"""

from __future__ import annotations

import argparse
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "src"))

from equiflow.config import (  # noqa: E402
    RAW_SEED_DIR,
    SEED_END_DATE,
    SEED_START_DATE,
    TICKERS_BY_EXCHANGE,
)
from equiflow.extract import (  # noqa: E402
    EquiflowExtractError,
    _new_live_session,
    fetch_symbol_csv_live,
)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--start", default=SEED_START_DATE)
    parser.add_argument("--end", default=SEED_END_DATE)
    parser.add_argument(
        "--tickers",
        default=None,
        help="comma-separated ticker subset (default: all 9)",
    )
    args = parser.parse_args()

    all_tickers = [t for tickers in TICKERS_BY_EXCHANGE.values() for t in tickers]
    tickers = args.tickers.split(",") if args.tickers else all_tickers

    RAW_SEED_DIR.mkdir(parents=True, exist_ok=True)
    session = _new_live_session()

    for symbol in tickers:
        out_path = RAW_SEED_DIR / f"{symbol}.csv"
        if out_path.exists():
            print(f"skip {symbol}: already cached at {out_path}")
            continue
        print(f"fetching {symbol} {args.start}..{args.end} ...", flush=True)
        try:
            csv_text = fetch_symbol_csv_live(symbol, args.start, args.end, session=session)
        except EquiflowExtractError as e:
            print(f"STOPPED at {symbol}: {e}", file=sys.stderr)
            print(
                f"{len([t for t in tickers if (RAW_SEED_DIR / f'{t}.csv').exists()])}/"
                f"{len(tickers)} tickers written so far. Rerun later to resume.",
                file=sys.stderr,
            )
            sys.exit(1)
        out_path.write_text(csv_text)
        row_count = csv_text.count("\n") - 1
        print(f"  -> wrote {row_count} rows to {out_path}")

    print("done.")


if __name__ == "__main__":
    main()
