#!/usr/bin/env python3
"""
Find stocks with intraday moves of at least +75% over the past six months.

The script uses Polygon.io's aggregates endpoints to identify qualifying days,
collects minute-level data to pinpoint the first timestamp where the move
occurred, and writes the results to a CSV file.
"""
from __future__ import annotations

import os
import sys
import time
import json
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timedelta, timezone, date
from pathlib import Path
from typing import Any, Dict, Iterable, List, Optional, Tuple
from urllib.parse import parse_qs, urlparse

import pandas as pd
import requests


API_BASE_URL = "https://api.polygon.io"
GROUPED_ENDPOINT = "/v2/aggs/grouped/locale/us/market/stocks/{trade_date}"
MINUTE_ENDPOINT = "/v2/aggs/ticker/{ticker}/range/1/minute/{start}/{end}"
REFERENCE_TICKERS_ENDPOINT = "/v3/reference/tickers"
RESULT_CSV = "intraday_movers_50pct_with_timestamps.csv"
ERROR_LOG = "intraday_movers_errors.log"

THRESHOLD_PCT = 40.0  # percentage threshold for final results (optimized from testing)
DAILY_BAR_THRESHOLD_PCT = 25.0  # lower threshold for initial daily bar filtering
MAX_WORKERS = 10
MIN_DAILY_VOLUME = 370000  # Learned from Discord trading room (was 5000)
MIN_CLOSE_CHANGE_PCT = 0  # Only gainers (positive close change)
MIN_ACTIVE_MINUTES = 300  # At least 300 minutes with >1k volume (sustained activity)
MAX_FIRST_HOUR_PCT = 75  # First hour can't exceed 75% of total volume (not front-loaded)
RATE_LIMIT_SLEEP = 0.25
MAX_RETRIES = 5
BACKOFF_FACTOR = 2.0
REQUEST_TIMEOUT = 30

SUPPORTED_EXCHANGES: Optional[set[str]] = None  # None -> include all exchanges
ALLOWED_SECURITY_TYPES = {
    "CS",  # Common stock
}


def normalize_ticker_key(symbol: str) -> str:
    """Normalize a ticker symbol for dictionary lookups."""
    return "".join(ch for ch in symbol.upper() if ch.isalnum())


def derive_clean_ticker(
    raw_ticker: str,
    ticker_root: Optional[str],
    ticker_suffix: Optional[str],
    locale: Optional[str],
) -> str:
    """
    Produce a display-friendly ticker symbol.

    For non-US listings, we strip exchange suffixes when present. For US listings,
    we keep the raw ticker so that share-class suffixes (e.g., BRK.B) remain intact.
    """
    if not raw_ticker:
        return raw_ticker

    locale = (locale or "").lower()
    raw_upper = raw_ticker.upper()

    if locale and locale != "us":
        if ticker_root:
            return ticker_root.upper()
        if "." in raw_upper:
            return raw_upper.split(".", 1)[0]

    return raw_upper


def extract_metadata_from_item(item: Dict[str, Any]) -> Optional[Tuple[set[str], Dict[str, Any]]]:
    """Convert a Polygon reference ticker payload into normalized metadata."""
    raw_ticker = item.get("ticker")
    if not raw_ticker:
        return None

    security_type = (item.get("type") or "").upper()
    if security_type not in ALLOWED_SECURITY_TYPES:
        return None

    ticker_root = item.get("ticker_root")
    ticker_suffix = item.get("ticker_suffix")
    locale = item.get("locale")

    metadata: Dict[str, Any] = {
        "type": security_type,
        "market_cap": item.get("market_cap"),
        "raw_ticker": raw_ticker.upper(),
        "clean_ticker": derive_clean_ticker(
            raw_ticker, ticker_root, ticker_suffix, locale
        ),
        "locale": locale,
        "primary_exchange": item.get("primary_exchange"),
    }

    keys = {raw_ticker.upper(), normalize_ticker_key(raw_ticker)}
    return keys, metadata


def load_ticker_universe(path: Path) -> Tuple[Dict[str, Dict[str, Any]], set[str]]:
    """Load ticker metadata from a local SEC list JSON file."""
    if not path.is_file():
        raise FileNotFoundError(f"Ticker universe file not found: {path}")

    with path.open("r", encoding="utf-8") as fh:
        data = json.load(fh)

    universe: Dict[str, Dict[str, Any]] = {}
    primary_symbols: set[str] = set()
    if isinstance(data, dict):
        iterable = data.values()
    elif isinstance(data, list):
        iterable = data
    else:
        iterable = []

    for entry in iterable:
        if not isinstance(entry, dict):
            continue
        ticker = entry.get("ticker") or entry.get("symbol")
        if not ticker:
            continue

        ticker_upper = ticker.upper()
        metadata = {
            "type": None,
            "market_cap": None,
            "raw_ticker": ticker_upper,
            "clean_ticker": derive_clean_ticker(ticker_upper, None, None, "us"),
            "locale": "us",
            "primary_exchange": None,
        }

        primary_symbols.add(ticker_upper)
        universe[ticker_upper] = metadata
        universe[normalize_ticker_key(ticker_upper)] = metadata

    return universe, primary_symbols


class ErrorTracker:
    """Simple counter to keep track of errors encountered during execution."""

    def __init__(self) -> None:
        self.count = 0
        self._lock = threading.Lock()

    def increment(self) -> None:
        with self._lock:
            self.count += 1


def setup_logger(log_path: Path) -> logging.Logger:
    """
    Configure a logger that writes error messages to the provided file path.

    Parameters
    ----------
    log_path : Path
        Filesystem path where the log file should be created.

    Returns
    -------
    logging.Logger
        Configured logger instance.
    """
    logger = logging.getLogger("intraday_movers")
    if logger.handlers:
        return logger

    logger.setLevel(logging.INFO)
    handler = logging.FileHandler(log_path, mode="w", encoding="utf-8")
    formatter = logging.Formatter("%(asctime)s %(levelname)s: %(message)s")
    handler.setFormatter(formatter)
    logger.addHandler(handler)
    logger.propagate = False
    return logger


def load_env_file(path: Path) -> None:
    """
    Load environment variables from a simple KEY=VALUE formatted file.

    Existing environment variables are preserved; only missing ones are added.

    Parameters
    ----------
    path : Path
        Path to the .env file.
    """
    if not path.is_file():
        return

    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value


def get_api_key() -> str:
    """
    Retrieve the Polygon.io API key from the environment.

    Returns
    -------
    str
        API key string.

    Raises
    ------
    RuntimeError
        If the environment variable is missing or empty.
    """
    api_key = os.environ.get("POLYGON_API_KEY")
    if not api_key:
        raise RuntimeError(
            "Missing Polygon API key. Please set the POLYGON_API_KEY environment variable."
        )
    return api_key


def daterange(start: date, end: date) -> Iterable[date]:
    """
    Generate dates from start to end (inclusive).

    Parameters
    ----------
    start : date
        Start date.
    end : date
        End date.

    Yields
    ------
    date
        Each date in the range.
    """
    delta_days = (end - start).days
    for offset in range(delta_days + 1):
        yield start + timedelta(days=offset)


def extract_cursor(next_url: Optional[str]) -> Optional[str]:
    """
    Extract a pagination cursor from Polygon's next_url field.

    Parameters
    ----------
    next_url : str or None
        URL that may contain a cursor query parameter.

    Returns
    -------
    str or None
        Cursor string suitable for the next request.
    """
    if not next_url:
        return None
    try:
        query = parse_qs(urlparse(next_url).query)
    except ValueError:
        return None
    cursor_values = query.get("cursor")
    if not cursor_values:
        return None
    return cursor_values[0]


def make_request(
    session: requests.Session,
    url: str,
    params: Dict[str, str],
    logger: logging.Logger,
    errors: ErrorTracker,
) -> Optional[Dict]:
    """
    Perform an HTTP GET request with retry and basic rate limiting.

    Parameters
    ----------
    session : requests.Session
        Reusable HTTP session.
    url : str
        Target URL.
    params : Dict[str, str]
        Query parameters.
    logger : logging.Logger
        Logger for error reporting.
    errors : ErrorTracker
        Shared error counter.

    Returns
    -------
    dict or None
        Parsed JSON response when successful, otherwise None.
    """
    sleep_interval = RATE_LIMIT_SLEEP
    for attempt in range(1, MAX_RETRIES + 1):
        try:
            response = session.get(url, params=params, timeout=REQUEST_TIMEOUT)
        except requests.RequestException as exc:
            logger.error("Request error (%s): %s", url, exc)
            errors.increment()
            time.sleep(sleep_interval)
            sleep_interval *= BACKOFF_FACTOR
            continue

        if response.status_code == 429:
            logger.error("Rate limit hit for %s. Retrying (attempt %d).", url, attempt)
            errors.increment()
            time.sleep(sleep_interval)
            sleep_interval *= BACKOFF_FACTOR
            continue

        if response.status_code >= 400:
            safe_params = dict(params)
            safe_params.pop("apiKey", None)
            logger.error(
                "HTTP %s for %s with params %s",
                response.status_code,
                url,
                safe_params,
            )
            errors.increment()
            return None

        try:
            data = response.json()
        except ValueError as exc:
            logger.error("Invalid JSON from %s: %s", url, exc)
            errors.increment()
            return None

        if data.get("status") not in {"OK", "ok"}:
            logger.error("Polygon API error for %s: %s", url, data)
            errors.increment()
            return None

        time.sleep(RATE_LIMIT_SLEEP)
        return data

    logger.error("Exceeded retry attempts for %s", url)
    return None


def fetch_grouped_daily(
    session: requests.Session,
    trade_date: date,
    api_key: str,
    logger: logging.Logger,
    errors: ErrorTracker,
) -> List[Dict]:
    """
    Fetch grouped daily aggregates (all tickers) for a given trading date.

    Parameters
    ----------
    session : requests.Session
        Reusable HTTP session.
    trade_date : date
        Target trading day.
    api_key : str
        Polygon API key.
    logger : logging.Logger
        Logger for error reporting.
    errors : ErrorTracker
        Shared error counter.

    Returns
    -------
    list
        List of aggregate bars returned by Polygon, empty list on failure.
    """
    endpoint = API_BASE_URL + GROUPED_ENDPOINT.format(trade_date=trade_date.isoformat())
    params = {"adjusted": "true", "apiKey": api_key}
    payload = make_request(session, endpoint, params, logger, errors)
    if not payload:
        return []
    return payload.get("results", []) or []


def fetch_supported_tickers(
    session: requests.Session,
    api_key: str,
    logger: logging.Logger,
    errors: ErrorTracker,
) -> Dict[str, Dict[str, Any]]:
    """
    Build a mapping of ticker symbols with metadata required for filtering output.

    Parameters
    ----------
    session : requests.Session
        Reusable HTTP session.
    api_key : str
        Polygon API key.
    logger : logging.Logger
        Logger for error reporting.
    errors : ErrorTracker
        Shared error counter.

    Returns
    -------
    dict
        Mapping of normalized ticker keys to metadata including market cap and display symbol.
    """
    supported: Dict[str, Dict[str, Any]] = {}
    endpoint = API_BASE_URL + REFERENCE_TICKERS_ENDPOINT

    exchanges = SUPPORTED_EXCHANGES if SUPPORTED_EXCHANGES else [None]

    for exchange in exchanges:
        cursor: Optional[str] = None
        while True:
            params: Dict[str, str] = {
                "market": "stocks",
                "active": "true",
                "limit": "1000",
                "apiKey": api_key,
            }
            if exchange:
                params["primary_exchange"] = exchange

            if cursor:
                params["cursor"] = cursor

            payload = make_request(session, endpoint, params, logger, errors)
            if not payload:
                break

            results = payload.get("results") or []
            for item in results:
                metadata_result = extract_metadata_from_item(item)
                if not metadata_result:
                    continue

                keys, metadata = metadata_result
                for key in keys:
                    supported[key] = metadata

            cursor = extract_cursor(payload.get("next_url"))
            if not cursor:
                break

    if not supported:
        logger.error(
            "Failed to load supported tickers; results may be empty."
        )
    return supported


def fetch_single_ticker_metadata(
    session: requests.Session,
    ticker: str,
    api_key: str,
    logger: logging.Logger,
    errors: ErrorTracker,
) -> Tuple[str, Optional[Tuple[set[str], Dict[str, Any]]]]:
    """
    Fetch metadata for a single ticker when it is missing from the cached map.

    Returns
    -------
    tuple
        (status, metadata_result)

        status is one of:
            - "ok": metadata_result is a tuple of (keys, metadata)
            - "not_allowed": symbol is not an allowed security type
            - "error": lookup failed for another reason
    """
    endpoint = API_BASE_URL + f"/v3/reference/tickers/{ticker.upper()}"
    params = {"apiKey": api_key}
    payload = make_request(session, endpoint, params, logger, errors)
    if not payload:
        return "error", None

    item = payload.get("results")
    if not item:
        return "error", None

    security_type = (item.get("type") or "").upper()
    if security_type not in ALLOWED_SECURITY_TYPES:
        return "not_allowed", None

    metadata_result = extract_metadata_from_item(item)
    if not metadata_result:
        return "error", None

    return "ok", metadata_result


def fetch_minute_bars(
    session: requests.Session,
    ticker: str,
    trade_date: date,
    api_key: str,
    logger: logging.Logger,
    errors: ErrorTracker,
) -> List[Dict]:
    """
    Retrieve minute-level bars for the specified ticker and trading date.

    Parameters
    ----------
    session : requests.Session
        Reusable HTTP session.
    ticker : str
        Stock ticker symbol.
    trade_date : date
        Trading date of interest.
    api_key : str
        Polygon API key.
    logger : logging.Logger
        Logger for error reporting.
    errors : ErrorTracker
        Shared error counter.

    Returns
    -------
    list
        Minute bars sorted chronologically; empty list when data is unavailable.
    """
    start = trade_date.isoformat()
    end = (trade_date + timedelta(days=1)).isoformat()
    endpoint = API_BASE_URL + MINUTE_ENDPOINT.format(
        ticker=ticker,
        start=start,
        end=end,
    )
    params = {"adjusted": "true", "limit": "50000", "apiKey": api_key}
    payload = make_request(session, endpoint, params, logger, errors)
    if not payload:
        return []
    return payload.get("results", []) or []


def ms_to_iso(timestamp_ms: int) -> str:
    """
    Convert a millisecond epoch timestamp to an ISO-8601 string in UTC.

    Parameters
    ----------
    timestamp_ms : int
        Epoch timestamp in milliseconds.

    Returns
    -------
    str
        ISO formatted timestamp.
    """
    dt = datetime.fromtimestamp(timestamp_ms / 1000, tz=timezone.utc)
    return dt.isoformat()


def find_threshold_timestamp(
    minute_bars: Iterable[Dict],
    open_price: Optional[float],
    low_price: Optional[float],
    threshold_pct: float = THRESHOLD_PCT,
) -> Optional[str]:
    """Find the earliest timestamp where price exceeded the specified threshold."""
    bars = sorted(minute_bars, key=lambda item: item.get("t", 0))
    if not bars:
        return None

    ratio = threshold_pct / 100.0
    open_threshold = (
        open_price * (1 + ratio) if open_price and open_price > 0 else None
    )
    running_low = low_price if low_price and low_price > 0 else float("inf")

    for bar in bars:
        high = bar.get("h")
        low = bar.get("l")
        timestamp = bar.get("t")

        if low is not None and low > 0:
            running_low = min(running_low, low)

        if high is None or timestamp is None:
            continue

        candidates: List[float] = []
        if open_threshold is not None:
            candidates.append(open_threshold)
        if running_low != float("inf"):
            candidates.append(running_low * (1 + ratio))

        if candidates and any(high >= threshold for threshold in candidates):
            return ms_to_iso(timestamp)

    return None


def calculate_volume_distribution(minute_bars: List[Dict], max_move: float) -> Dict[str, Any]:
    """
    Calculate volume distribution metrics to filter out front-loaded or low-activity stocks.

    Exception: If move >= 75%, allow front-loaded stocks (big first-hour spikes are tradeable).

    Returns metrics including active minutes and first hour volume percentage.
    """
    if not minute_bars:
        return {
            "active_minutes": 0,
            "first_hour_volume_pct": 0,
            "passes_filters": False,
        }

    bars = sorted(minute_bars, key=lambda b: b.get("t", 0))

    total_volume = sum(b.get("v", 0) for b in bars)
    active_minutes = sum(1 for b in bars if b.get("v", 0) >= 1000)

    # Calculate first hour volume (first 60 bars)
    first_hour_volume = sum(b.get("v", 0) for i, b in enumerate(bars) if i < 60)
    first_hour_pct = (first_hour_volume / total_volume * 100) if total_volume > 0 else 0

    # Check if passes filters
    # Exception: If move >= 75%, ignore front-loaded filter (first hour spikes are OK)
    if max_move >= 75.0:
        passes_filters = active_minutes >= MIN_ACTIVE_MINUTES
    else:
        passes_filters = (
            active_minutes >= MIN_ACTIVE_MINUTES
            and first_hour_pct <= MAX_FIRST_HOUR_PCT
        )

    return {
        "active_minutes": active_minutes,
        "first_hour_volume_pct": round(first_hour_pct, 1),
        "passes_filters": passes_filters,
    }


def process_symbol_task(
    task: Dict[str, Any],
    api_key: str,
    logger: logging.Logger,
    errors: ErrorTracker,
) -> Optional[Dict[str, object]]:
    """Fetch minute data and recalculate actual moves including pre-market."""
    with requests.Session() as session:
        minute_bars = fetch_minute_bars(
            session=session,
            ticker=task["ticker"],
            trade_date=task["trade_date"],
            api_key=api_key,
            logger=logger,
            errors=errors,
        )

        market_cap = task.get("market_cap")
        if market_cap is None:
            status, metadata_result = fetch_single_ticker_metadata(
                session=session,
                ticker=task["ticker"],
                api_key=api_key,
                logger=logger,
                errors=errors,
            )
            if status == "ok" and metadata_result:
                _, metadata = metadata_result
                market_cap = metadata.get("market_cap")
            else:
                market_cap = None

    if not minute_bars:
        logger.warning(
            "Missing minute data for %s on %s; using daily bar data.",
            task["ticker"],
            task["trade_date"],
        )
        # Fall back to daily bar data if no minute bars
        event = {
            "ticker": task["display_ticker"],
            "original_ticker": task["original_ticker"],
            "date": task["trade_date"].isoformat(),
            "timestamp_of_75pct_move": None,
            "open": task["open_price"],
            "high": task["high_price"],
            "low": task["low_price"],
            "close": task["close_price"],
            "volume": task["volume"],
            "market_cap": market_cap,
            "max_intraday_move_pct": task["max_move"],
            "close_change_pct": task["close_change_pct"],
        }
        return event

    # Calculate actual OHLCV from minute bars (includes pre-market!)
    bars = sorted(minute_bars, key=lambda b: b.get("t", 0))

    all_opens = [b.get("o") for b in bars if b.get("o") is not None]
    all_highs = [b.get("h") for b in bars if b.get("h") is not None]
    all_lows = [b.get("l") for b in bars if b.get("l") is not None]
    all_closes = [b.get("c") for b in bars if b.get("c") is not None]
    all_volumes = [b.get("v", 0) for b in bars]

    if not all_opens or not all_highs or not all_lows or not all_closes:
        logger.warning(
            "Incomplete minute bar data for %s on %s; using daily bar data.",
            task["ticker"],
            task["trade_date"],
        )
        # Fall back to daily bar data
        event = {
            "ticker": task["display_ticker"],
            "original_ticker": task["original_ticker"],
            "date": task["trade_date"].isoformat(),
            "timestamp_of_75pct_move": None,
            "open": task["open_price"],
            "high": task["high_price"],
            "low": task["low_price"],
            "close": task["close_price"],
            "volume": task["volume"],
            "market_cap": market_cap,
            "max_intraday_move_pct": task["max_move"],
            "close_change_pct": task["close_change_pct"],
        }
        return event

    # Actual values from minute bars
    actual_open = all_opens[0]  # First open of the day
    actual_high = max(all_highs)  # Session high
    actual_low = min(all_lows)  # Session low
    actual_close = all_closes[-1]  # Last close
    actual_volume = sum(all_volumes)  # Total volume

    # Recalculate moves from actual minute bar data
    actual_open_to_high, actual_low_to_high, actual_close_change = compute_intraday_metrics(
        actual_open, actual_high, actual_low, actual_close
    )

    actual_max_move = max(
        [x for x in [actual_open_to_high, actual_low_to_high] if x is not None],
        default=0
    )

    # Check volume distribution (filter out front-loaded or low-activity stocks)
    # Exception: Allow front-loaded if move >= 75% (first hour spikes are tradeable)
    volume_metrics = calculate_volume_distribution(minute_bars, actual_max_move)
    if not volume_metrics["passes_filters"]:
        logger.info(
            "Filtered out %s on %s: active_minutes=%d, first_hour_pct=%.1f%%, move=%.1f%%",
            task["ticker"],
            task["trade_date"],
            volume_metrics["active_minutes"],
            volume_metrics["first_hour_volume_pct"],
            actual_max_move,
        )
        return None  # Filter out this stock

    # Find timestamp when threshold was hit
    timestamp_75 = find_threshold_timestamp(
        minute_bars,
        actual_open,
        actual_low,
        THRESHOLD_PCT,
    )

    if timestamp_75 is None:
        logger.info(
            "Unable to determine %.0f%% threshold timestamp for %s on %s.",
            THRESHOLD_PCT,
            task["ticker"],
            task["trade_date"],
        )

    event = {
        "ticker": task["display_ticker"],
        "original_ticker": task["original_ticker"],
        "date": task["trade_date"].isoformat(),
        "timestamp_of_75pct_move": timestamp_75,
        "open": actual_open,
        "high": actual_high,
        "low": actual_low,
        "close": actual_close,
        "volume": actual_volume,
        "market_cap": market_cap,
        "max_intraday_move_pct": actual_max_move,
        "close_change_pct": actual_close_change,
    }
    return event


def compute_intraday_metrics(
    open_price: Optional[float],
    high_price: Optional[float],
    low_price: Optional[float],
    close_price: Optional[float],
) -> Tuple[Optional[float], Optional[float], Optional[float]]:
    """
    Calculate key percentage moves used in the analysis.

    Parameters
    ----------
    open_price : float or None
        Opening price.
    high_price : float or None
        High price.
    low_price : float or None
        Low price.
    close_price : float or None
        Closing price.

    Returns
    -------
    tuple
        (open_to_high_pct, low_to_high_pct, close_change_pct)
    """
    open_to_high = None
    low_to_high = None
    close_change = None

    if (
        open_price is not None
        and high_price is not None
        and open_price > 0
        and high_price >= open_price
    ):
        open_to_high = ((high_price - open_price) / open_price) * 100

    if (
        low_price is not None
        and high_price is not None
        and low_price > 0
        and high_price >= low_price
    ):
        low_to_high = ((high_price - low_price) / low_price) * 100

    if (
        open_price is not None
        and close_price is not None
        and open_price > 0
    ):
        close_change = ((close_price - open_price) / open_price) * 100

    return open_to_high, low_to_high, close_change


def main() -> None:
    """Run the intraday mover detection workflow."""
    load_env_file(Path.cwd() / ".env")
    try:
        api_key = get_api_key()
    except RuntimeError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(1)

    log_path = Path.cwd() / ERROR_LOG
    logger = setup_logger(log_path)
    errors = ErrorTracker()

    session = requests.Session()
    unique_tickers: set[str] = set()
    qualifying_events: List[Dict[str, object]] = []
    unique_ticker_path = Path.cwd() / "unique_tickers.csv"
    seen_global_tickers: set[str] = set()
    if unique_ticker_path.exists():
        seen_global_tickers.update(
            line.strip()
            for line in unique_ticker_path.read_text(encoding="utf-8").splitlines()[1:]
            if line.strip()
        )
    analysis_tasks: List[Dict[str, Any]] = []

    today = datetime.now(timezone.utc).date()
    start_date = today - timedelta(days=180)

    print(f"Scanning for intraday movers from {start_date} to {today}...")

    total_days = 0
    try:
        ticker_universe_path = Path.cwd() / "tickers.json"
        supported_ticker_info, allowed_primary_symbols = load_ticker_universe(ticker_universe_path)
        print(f"Loaded {len(allowed_primary_symbols)} tickers from {ticker_universe_path.name}.")

        for trade_date in daterange(start_date, today):
            grouped_results = fetch_grouped_daily(
                session=session,
                trade_date=trade_date,
                api_key=api_key,
                logger=logger,
                errors=errors,
            )

            if not grouped_results:
                continue

            total_days += 1
            for bar in grouped_results:
                ticker = bar.get("T")
                if not ticker:
                    continue

                ticker_upper = ticker.upper()
                normalized_key = normalize_ticker_key(ticker_upper)

                if (
                    ticker_upper not in allowed_primary_symbols
                    and normalized_key not in supported_ticker_info
                ):
                    continue

                ticker_info: Optional[Dict[str, Any]] = None
                lookup_keys = (ticker_upper, normalized_key)

                for key in lookup_keys:
                    value = supported_ticker_info.get(key)
                    if value:
                        ticker_info = value
                        break

                if ticker_info is None:
                    status, metadata_result = fetch_single_ticker_metadata(
                        session=session,
                        ticker=ticker,
                        api_key=api_key,
                        logger=logger,
                        errors=errors,
                    )
                    if status == "ok" and metadata_result:
                        keys, metadata = metadata_result
                        for key in keys:
                            supported_ticker_info[key] = metadata
                        allowed_primary_symbols.add(metadata.get("raw_ticker", ticker_upper))
                        ticker_info = metadata
                    else:
                        minimal_metadata: Dict[str, Any] = {
                            "type": None,
                            "market_cap": None,
                            "raw_ticker": ticker_upper,
                            "clean_ticker": ticker_upper,
                            "locale": None,
                            "primary_exchange": None,
                        }
                        for key in lookup_keys:
                            supported_ticker_info.setdefault(key, minimal_metadata)
                        allowed_primary_symbols.add(ticker_upper)
                        ticker_info = minimal_metadata

                display_ticker = ticker_info.get("clean_ticker") if ticker_info else ticker_upper

                if display_ticker not in unique_tickers:
                    unique_tickers.add(display_ticker)
                    if display_ticker not in seen_global_tickers:
                        with unique_ticker_path.open("a", encoding="utf-8") as fh:
                            fh.write(f"{display_ticker}\n")
                        seen_global_tickers.add(display_ticker)
                    if len(unique_tickers) % 100 == 0:
                        print(
                            f"Processed {len(unique_tickers)} unique tickers so far..."
                        )

                open_price = bar.get("o")
                high_price = bar.get("h")
                low_price = bar.get("l")
                close_price = bar.get("c")
                volume = bar.get("v")

                if volume is None or volume < MIN_DAILY_VOLUME:
                    continue

                (
                    open_to_high_pct,
                    low_to_high_pct,
                    close_change_pct,
                ) = compute_intraday_metrics(open_price, high_price, low_price, close_price)

                # Filter: Only gainers (learned from Discord trading room)
                if close_change_pct is None or close_change_pct < MIN_CLOSE_CHANGE_PCT:
                    continue

                market_cap = ticker_info.get("market_cap") if ticker_info else None

                # Use lower threshold for initial filtering (catches pre-market spikes)
                qualifies = (
                    (open_to_high_pct is not None and open_to_high_pct >= DAILY_BAR_THRESHOLD_PCT)
                    or (low_to_high_pct is not None and low_to_high_pct >= DAILY_BAR_THRESHOLD_PCT)
                )

                if not qualifies:
                    continue

                max_move = max(
                    value
                    for value in (open_to_high_pct, low_to_high_pct)
                    if value is not None
                )
                analysis_tasks.append(
                    {
                        "ticker": ticker,
                        "display_ticker": display_ticker,
                        "original_ticker": (
                            ticker_info.get("raw_ticker") if ticker_info else ticker_upper
                        ),
                        "trade_date": trade_date,
                        "open_price": open_price,
                        "high_price": high_price,
                        "low_price": low_price,
                        "close_price": close_price,
                        "volume": volume,
                        "market_cap": market_cap,
                        "max_move": max_move,
                        "close_change_pct": close_change_pct,
                    }
                )
    finally:
        session.close()

    if analysis_tasks:
        print(
            f"Processing {len(analysis_tasks)} qualifying move candidates with up to {MAX_WORKERS} workers..."
        )
        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            future_to_task = {
                executor.submit(process_symbol_task, task, api_key, logger, errors): task
                for task in analysis_tasks
            }

            for idx, future in enumerate(as_completed(future_to_task), 1):
                task = future_to_task[future]
                try:
                    result = future.result()
                except Exception as exc:
                    logger.error(
                        "Minute processing failed for %s on %s: %s",
                        task["ticker"],
                        task["trade_date"],
                        exc,
                    )
                    errors.increment()
                    continue

                if result:
                    qualifying_events.append(result)

                if idx % 100 == 0:
                    print(
                        f"Completed {idx}/{len(analysis_tasks)} minute analyses..."
                    )
    else:
        print(f"No daily qualifiers met the {THRESHOLD_PCT}% move requirement.")

    if qualifying_events:
        df = pd.DataFrame(qualifying_events)
        column_order = [
            "ticker",
            "original_ticker",
            "date",
            "timestamp_of_75pct_move",
            "open",
            "high",
            "low",
            "close",
            "volume",
            "market_cap",
            "max_intraday_move_pct",
            "close_change_pct",
        ]
        df = df.reindex(columns=column_order)
        df.sort_values(by="max_intraday_move_pct", ascending=False, inplace=True)
        output_path = Path.cwd() / RESULT_CSV
        df.to_csv(output_path, index=False)
        print(f"Saved {len(df)} qualifying moves to {output_path}.")
    else:
        print("No qualifying intraday moves found in the selected period.")

    print(f"Processed {len(unique_tickers)} unique tickers across {total_days} trading days.")
    print(f"Encountered {errors.count} errors. See {log_path} for details.")


if __name__ == "__main__":
    main()
