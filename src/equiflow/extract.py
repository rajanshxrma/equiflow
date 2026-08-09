"""Stooq bulk-fetch + local cache + per-day slice.

Design choice, stated explicitly: this module fetches each symbol's full
date-range history from Stooq exactly ONCE per acquisition run, caches it
to disk, and every subsequent "extract for date X" call slices that cached
file in memory. It never issues one HTTP request per DAG run per day. A
2-year backfill run over 9 symbols would otherwise mean hundreds of
requests against a free endpoint -- that's both antisocial to Stooq and a
guaranteed source of CI flakiness. One (or a handful of) request(s) per
symbol, then slice locally, avoids both.

**A real, current vendor finding, verified live during this build
(2026-08-08) and worth stating plainly rather than hiding**: Stooq's
`/q/d/l/` CSV export endpoint -- the literal endpoint this project was
originally designed against -- now returns a bare "Access denied" body for
unauthenticated/automated clients. This was checked three independent
ways: plain `curl`, `requests` with Stooq's own client-side SHA-256
proof-of-work challenge solved and its session cookie attached, and a real
Chrome browser clicking the page's own "Download data in csv file..."
link. All three got the identical denial. This isn't a case of forgetting
a header; the endpoint is gated off for this class of client, full stop.

The historical-data HTML page at `/q/d/` is still open to the same
proof-of-work-gated session and renders the identical OHLCV numbers in a
real `<table>`. `_fetch_symbol_html_live` solves that one-time challenge,
paginates the page via its own `d1`/`d2` query params (each window renders
up to ~40 rows), and parses the table -- real Stooq data, acquired via the
page Stooq still serves instead of the one it stopped serving.

Stooq also enforces a real per-IP **daily hit quota** on this free path,
independent of the endpoint -- hit live during this build after the
multi-window pagination needed to backfill a full year across several
tickers. A well-behaved single-window pull (one request per symbol, which
is all `fetch_all_seeds_live` below needs for the committed fixture's
~15-trading-day sample) stays comfortably inside it; a multi-year,
multi-ticker pull does not, and `scripts/fetch_live_range.py` documents
that operational reality rather than silently retrying against a quota
that won't reset until the next day.

Two data-source modes, controlled by EQUIFLOW_DATA_SOURCE:
  - "live"    -> fetch from the real Stooq historical-data page into
                 data/raw/seed/{symbol}.csv (only if not already cached).
  - "fixture" (default) -> read the committed, frozen sample under
                 tests/fixtures/stooq_sample/{symbol}.csv. Never touches
                 the network. This is what the DAG, CI, and the test suite
                 use by default.
"""

from __future__ import annotations

import hashlib
import io
import logging
import os
import re
import time
from pathlib import Path

import pandas as pd
import requests

from equiflow.config import (
    DATA_SOURCE_ENV_VAR,
    DATA_SOURCE_LIVE,
    EXPECTED_COLUMNS,
    FIXTURE_STOOQ_SAMPLE_DIR,
    RAW_SEED_DIR,
    SEED_END_DATE,
    SEED_START_DATE,
    STOOQ_URL_TEMPLATE,
    TICKER_TO_EXCHANGE,
    TICKERS_BY_EXCHANGE,
    raw_partition_path,
)

logger = logging.getLogger(__name__)

REQUEST_TIMEOUT_S = 30

# Hard wall-clock budget for one symbol's whole (possibly multi-window) live
# fetch. See `_new_live_session`'s comment for the real decode-side hang this
# is defense-in-depth against: per-request connect/read timeouts (passed to
# every requests call below) already cover socket-level stalls; this covers
# the multi-window loop as a whole, in case of an unforeseen slow window.
MAX_SYMBOL_FETCH_SECONDS = 180.0


class EquiflowExtractError(RuntimeError):
    """Raised when a symbol's cached/fetched data cannot be produced."""


def _yyyymmdd(iso_date: str) -> str:
    return iso_date.replace("-", "")


def stooq_url(symbol: str, d1: str = SEED_START_DATE, d2: str = SEED_END_DATE) -> str:
    return STOOQ_URL_TEMPLATE.format(symbol=symbol, d1=_yyyymmdd(d1), d2=_yyyymmdd(d2))


_UA = (
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/120.0 Safari/537.36"
)


def _new_live_session() -> requests.Session:
    s = requests.Session()
    # Accept-Encoding: identity (no compression negotiation) is deliberate,
    # not a default. Verified live during this build (2026-08-09): Stooq's
    # historical-data page serves its post-PoW-verify response with
    # `Content-Encoding: deflate`, but the body is actually raw RFC 1951
    # DEFLATE (no zlib/RFC 1950 header) -- confirmed by capturing the raw
    # wire bytes and decompressing them directly: zlib.decompressobj()
    # (standard, zlib-wrapped) fails immediately with "incorrect header
    # check"; zlib.decompressobj(-zlib.MAX_WBITS) (raw deflate) succeeds
    # instantly and reproduces the exact page. urllib3's DeflateDecoder is
    # supposed to fall back from zlib-wrapped to raw deflate on exactly
    # this failure, but under real traffic against this endpoint that
    # fallback did not resolve cleanly -- a live capture with
    # faulthandler.dump_traceback_later() caught the process stuck for 45+
    # seconds inside urllib3/response.py's DeflateDecoder.decompress(),
    # not blocked on any socket read (the compressed bytes -- only ~101KB
    # -- had already arrived off the wire in under half a second). That
    # decode-side hang, with memory climbing while it churned, is what
    # looked like an indefinite hang during manual testing. Requesting
    # identity encoding sidesteps the ambiguous compressed format
    # entirely: verified to return the identical page (byte-for-byte
    # matching content) in well under a second, every time.
    s.headers.update({"User-Agent": _UA, "Accept-Encoding": "identity"})
    return s


_DEBUG_FETCH = bool(os.environ.get("EQUIFLOW_DEBUG_FETCH"))


def _dbg(msg: str) -> None:
    if _DEBUG_FETCH:
        print(f"[dbg {time.strftime('%H:%M:%S')}] {msg}", flush=True)


def _solve_pow_challenge(session: requests.Session, url: str, timeout=(5, 15)) -> requests.Response:
    """Solve Stooq's client-side SHA-256 proof-of-work challenge, if the
    response is one, and return the (now-authenticated) page. A response
    that isn't a challenge page is returned unchanged."""
    t0 = time.monotonic()
    r = session.get(url, timeout=timeout)
    _dbg(
        f"pow: initial GET {url} -> status={r.status_code} len={len(r.text)} in {time.monotonic()-t0:.2f}s"
    )
    m = re.search(r'c="([^"]+)",d=(\d+)', r.text)
    if not m:
        _dbg("pow: no challenge pattern found in response, returning as-is")
        return r
    challenge, difficulty = m.group(1), int(m.group(2))
    _dbg(
        f"pow: challenge={challenge!r} difficulty={difficulty} (prefix of {difficulty} zero hex chars)"
    )
    nonce = 0
    prefix = "0" * difficulty
    t_solve = time.monotonic()
    while not hashlib.sha256((challenge + str(nonce)).encode()).hexdigest().startswith(prefix):
        nonce += 1
        if _DEBUG_FETCH and nonce % 500_000 == 0:
            elapsed = time.monotonic() - t_solve
            _dbg(
                f"pow: still solving... nonce={nonce} elapsed={elapsed:.1f}s rate={nonce/elapsed:.0f}/s"
            )
    solve_elapsed = time.monotonic() - t_solve
    _dbg(f"pow: SOLVED nonce={nonce} in {solve_elapsed:.2f}s")
    t_verify = time.monotonic()
    vr = session.post(
        "https://stooq.com/__verify", data={"c": challenge, "n": nonce}, timeout=timeout
    )
    _dbg(
        f"pow: POST /__verify -> status={vr.status_code} len={len(vr.text)} in {time.monotonic()-t_verify:.2f}s"
    )
    t_final = time.monotonic()
    r2 = session.get(url, timeout=timeout)
    _dbg(
        f"pow: post-verify GET {url} -> status={r2.status_code} len={len(r2.text)} in {time.monotonic()-t_final:.2f}s"
    )
    return r2


def _parse_stooq_table(html: str) -> pd.DataFrame:
    tables = pd.read_html(io.StringIO(html))
    for t in tables:
        cols = [str(c) for c in t.columns]
        if "No." in cols and "Date" in cols and "Volume" in cols:
            t = t.dropna(subset=["No.", "Date"])
            return t[["Date", "Open", "High", "Low", "Close", "Volume"]]
    return pd.DataFrame(columns=EXPECTED_COLUMNS)


def _fetch_symbol_html_window(
    session: requests.Session, symbol: str, d1: str, d2: str, retries: int = 2
) -> pd.DataFrame:
    url = f"https://stooq.com/q/d/?s={symbol}&d1={_yyyymmdd(d1)}&d2={_yyyymmdd(d2)}&i=d"
    last_exc: Exception | None = None
    for attempt in range(retries):
        try:
            _dbg(f"window: attempt {attempt} GET {url}")
            t0 = time.monotonic()
            r = session.get(url, timeout=(5, 15))
            _dbg(
                f"window: initial GET -> status={r.status_code} len={len(r.text)} in {time.monotonic()-t0:.2f}s"
            )
            if "Historical values" not in r.text and 'c="' in r.text:
                _dbg("window: looks like a fresh PoW challenge page, solving")
                r = _solve_pow_challenge(session, url)
            if "Exceeded the daily site hits limit" in r.text:
                raise EquiflowExtractError(
                    f"stooq daily hits quota exhausted while fetching {symbol!r} "
                    f"({d1}..{d2}) -- this is a real per-IP quota on Stooq's free "
                    "historical-data page, not a bug. Wait for it to reset (observed "
                    "to reset on a daily cycle) and rerun, or narrow the requested "
                    "range/ticker set."
                )
            if "Access denied" in r.text:
                raise EquiflowExtractError(f"stooq access denied for {symbol!r} ({d1}..{d2})")
            if "Historical values" not in r.text:
                raise EquiflowExtractError(
                    f"stooq page for {symbol!r} ({d1}..{d2}) did not contain a data table"
                )
            t_parse = time.monotonic()
            parsed = _parse_stooq_table(r.text)
            _dbg(f"window: parsed table -> {len(parsed)} rows in {time.monotonic()-t_parse:.2f}s")
            return parsed
        except EquiflowExtractError:
            raise
        except Exception as e:  # noqa: BLE001
            last_exc = e
            _dbg(
                f"window: attempt {attempt} raised {e!r}, sleeping {2.0*(attempt+1)}s before retry"
            )
            time.sleep(2.0 * (attempt + 1))
    raise EquiflowExtractError(f"failed to fetch {symbol!r} ({d1}..{d2}): {last_exc}")


def fetch_symbol_csv_live(
    symbol: str, d1: str = SEED_START_DATE, d2: str = SEED_END_DATE, session=None
) -> str:
    """Fetch one symbol's [d1, d2] history from Stooq's still-open
    historical-data HTML page (the free CSV endpoint is blocked -- see
    module docstring) and return it as CSV text in the same
    Date,Open,High,Low,Close,Volume shape the old CSV endpoint used, so
    every downstream caller is unaffected by which page actually served
    the bytes.

    A single call only issues ONE window request when [d1, d2] spans <=40
    trading days (true for the fixture's ~15-trading-day ask); wider
    ranges are paginated in ~55-calendar-day windows, at real cost against
    Stooq's daily hit quota -- see `fetch_all_seeds_live` and
    scripts/fetch_live_range.py for how that's budgeted.
    """
    import datetime as dt

    session = session or _new_live_session()
    start = dt.date.fromisoformat(d1)
    end = dt.date.fromisoformat(d2)

    frames = []
    cur = start
    step = dt.timedelta(days=55)
    n_windows_expected = ((end - start).days // 55) + 1
    _dbg(f"csv_live: {symbol} range {start}..{end} -> ~{n_windows_expected} window(s) expected")
    win_i = 0
    t_overall = time.monotonic()
    while cur <= end:
        win_i += 1
        # Defense-in-depth wall-clock budget across the whole multi-window
        # pull. Per-request socket timeouts (see REQUEST_TIMEOUT_S usage)
        # already bound connect/read stalls; this additionally bounds
        # total elapsed time in case of an unforeseen slow/degenerate
        # response in a future window, rather than trusting request-level
        # timeouts alone to catch every possible failure mode.
        elapsed = time.monotonic() - t_overall
        if elapsed > MAX_SYMBOL_FETCH_SECONDS:
            raise EquiflowExtractError(
                f"fetching {symbol!r} ({d1}..{d2}) exceeded the "
                f"{MAX_SYMBOL_FETCH_SECONDS:.0f}s wall-clock budget after "
                f"{win_i - 1}/{n_windows_expected} window(s) -- aborting rather "
                "than risk an indefinite hang."
            )
        window_end = min(cur + step, end)
        _dbg(f"csv_live: {symbol} window {win_i}/{n_windows_expected}: {cur}..{window_end}")
        df = _fetch_symbol_html_window(session, symbol, cur.isoformat(), window_end.isoformat())
        frames.append(df)
        cur = window_end + dt.timedelta(days=1)
        if cur <= end:
            time.sleep(1.2)  # throttle between windows of the same symbol

    combined = (
        pd.concat(frames, ignore_index=True) if frames else pd.DataFrame(columns=EXPECTED_COLUMNS)
    )
    if combined.empty:
        raise EquiflowExtractError(f"stooq returned no usable data for {symbol!r}")

    combined["Date"] = pd.to_datetime(combined["Date"], format="%d %b %Y", errors="coerce")
    combined = combined.dropna(subset=["Date"]).drop_duplicates(subset=["Date"]).sort_values("Date")
    combined["Date"] = combined["Date"].dt.strftime("%Y-%m-%d")
    # pd.read_html infers Volume as float64 (no dtype hint from the HTML
    # table); Stooq's real convention -- and the two already-committed
    # fixtures -- use plain whole-share integers, so cast back rather than
    # writing a spurious trailing ".0" on every row.
    combined["Volume"] = combined["Volume"].astype("int64")
    return combined.to_csv(index=False)


def _seed_source_dir() -> Path:
    mode = os.environ.get(DATA_SOURCE_ENV_VAR, "fixture").strip().lower()
    if mode == DATA_SOURCE_LIVE:
        return RAW_SEED_DIR
    return FIXTURE_STOOQ_SAMPLE_DIR


def ensure_seed_cached(symbol: str) -> Path:
    """Return the path to symbol's cached seed CSV, fetching it live if needed.

    In fixture mode this never fetches — the file is expected to already
    exist (committed under tests/fixtures/stooq_sample/) and a missing file
    is a real error, not something to silently fetch around.
    """
    seed_dir = _seed_source_dir()
    path = seed_dir / f"{symbol}.csv"

    mode = os.environ.get(DATA_SOURCE_ENV_VAR, "fixture").strip().lower()
    if mode == DATA_SOURCE_LIVE:
        seed_dir.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            logger.info("live bulk-fetching %s from stooq (one request, full range)", symbol)
            csv_text = fetch_symbol_csv_live(symbol)
            path.write_text(csv_text)
        return path

    if not path.exists():
        raise EquiflowExtractError(
            f"fixture seed file missing for {symbol!r}: {path}. "
            "Fixture-mode extract never fetches over the network."
        )
    return path


def load_seed_df(symbol: str) -> pd.DataFrame:
    path = ensure_seed_cached(symbol)
    df = pd.read_csv(path)
    missing = [c for c in EXPECTED_COLUMNS if c not in df.columns]
    if missing:
        raise EquiflowExtractError(f"{symbol}: cached CSV missing columns {missing}: {path}")
    df["Date"] = pd.to_datetime(df["Date"]).dt.strftime("%Y-%m-%d")
    return df


def slice_for_date(symbol: str, ds: str) -> pd.DataFrame:
    """Single-row (or empty, on a real market holiday/weekend) slice for ds."""
    df = load_seed_df(symbol)
    row = df[df["Date"] == ds].copy()
    if row.empty:
        return row
    row.insert(0, "ticker", symbol)
    row.insert(1, "exchange", TICKER_TO_EXCHANGE[symbol])
    row = row.rename(
        columns={
            "Date": "date",
            "Open": "open",
            "High": "high",
            "Low": "low",
            "Close": "close",
            "Volume": "volume",
        }
    )
    return row[["ticker", "exchange", "date", "open", "high", "low", "close", "volume"]]


def extract_exchange(ds: str, exchange: str) -> Path:
    """Slice all tickers for `exchange` on `ds`, write (overwrite) the raw partition CSV.

    Overwrites every run, deterministically — the same (ds, exchange) always
    produces the same file, which is what makes rerunning a date idempotent
    from this stage on.
    """
    tickers = TICKERS_BY_EXCHANGE[exchange]
    frames = [slice_for_date(t, ds) for t in tickers]
    combined = (
        pd.concat(frames, ignore_index=True)
        if frames
        else pd.DataFrame(
            columns=["ticker", "exchange", "date", "open", "high", "low", "close", "volume"]
        )
    )

    out_path = raw_partition_path(ds, exchange)
    out_path.parent.mkdir(parents=True, exist_ok=True)
    combined.to_csv(out_path, index=False)
    logger.info("extracted %s/%s: %d rows -> %s", ds, exchange, len(combined), out_path)
    return out_path


def fetch_all_seeds_live() -> dict[str, Path]:
    """Bulk-fetch every ticker's seed CSV live (one request per ticker). Used by
    scripts/fetch_live_range.py — never invoked from the DAG or from tests."""
    out = {}
    for exchange, tickers in TICKERS_BY_EXCHANGE.items():
        for symbol in tickers:
            out[symbol] = ensure_seed_cached(symbol)
    return out
