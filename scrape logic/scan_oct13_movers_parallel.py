#!/usr/bin/env python3
"""
Ultra-fast parallel scanner for October 13, 2025 movers.
Uses concurrent requests to maximize API throughput.
"""

import csv
import os
import requests
from datetime import datetime, timedelta
from pathlib import Path
from concurrent.futures import ThreadPoolExecutor, as_completed
import threading

# Load API key
def load_env_file(path: Path) -> None:
    if not path.exists():
        return
    for raw_line in path.read_text(encoding="utf-8").splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#"):
            continue
        if "=" not in line:
            continue
        key, _, value = line.partition("=")
        key = key.strip()
        value = value.strip().strip('"').strip("'")
        if key and key not in os.environ:
            os.environ[key] = value

# Get the parent directory (one level up from scrape logic folder)
BASE_DIR = Path(__file__).parent.parent
env_path = BASE_DIR / ".env"
load_env_file(env_path)

API_KEY = os.environ.get("POLYGON_API_KEY")
if not API_KEY:
    raise ValueError("POLYGON_API_KEY not found")

# Constants
TARGET_DATE = "2025-10-13"
MIN_MAX_MOVE = 35.0
MAX_MARKET_CAP = 200_000_000
MIN_VOLUME_MULTIPLE = 30.0
MIN_DOLLAR_VOLUME = 75_000_000
THRESHOLD_PCT = 35.0
MAX_WORKERS = 20  # Concurrent requests
UNIQUE_TICKERS_FILE = BASE_DIR / "unique_tickers.csv"

# Thread-safe counters
lock = threading.Lock()
processed_count = 0
movers_found = 0

def get_minute_bars(ticker, date):
    """Fetch minute bars for a ticker on a date."""
    url = f"https://api.polygon.io/v2/aggs/ticker/{ticker}/range/1/minute/{date}/{date}"
    params = {"adjusted": "true", "sort": "asc", "limit": 50000, "apiKey": API_KEY}

    try:
        response = requests.get(url, params=params, timeout=15)
        if response.status_code == 200:
            data = response.json()
            return data.get("results", [])
    except Exception:
        pass
    return None

def get_market_cap(ticker):
    """Fetch market cap for a ticker."""
    url = f"https://api.polygon.io/v3/reference/tickers/{ticker}"
    params = {"apiKey": API_KEY}

    try:
        response = requests.get(url, params=params, timeout=10)
        if response.status_code == 200:
            data = response.json()
            results = data.get("results", {})
            return results.get("market_cap")
    except Exception:
        pass
    return None

def get_average_volume(ticker, end_date):
    """Calculate average volume from previous 20-30 days."""
    end_dt = datetime.strptime(end_date, "%Y-%m-%d")
    start_dt = end_dt - timedelta(days=40)
    start_date = start_dt.strftime("%Y-%m-%d")

    url = f"https://api.polygon.io/v2/aggs/ticker/{ticker}/range/1/day/{start_date}/{end_date}"
    params = {"adjusted": "true", "sort": "asc", "limit": 50, "apiKey": API_KEY}

    try:
        response = requests.get(url, params=params, timeout=10)
        if response.status_code == 200:
            data = response.json()
            results = data.get("results", [])
            if len(results) >= 2:
                volumes = [bar['v'] for bar in results[:-1]]
                if len(volumes) >= 5:
                    return sum(volumes) / len(volumes)
    except Exception:
        pass
    return None

def calculate_max_move(minute_bars):
    """Calculate max move % from minute bars."""
    if not minute_bars:
        return None

    opens = [bar.get('o', 0) for bar in minute_bars if bar.get('o', 0) > 0]
    highs = [bar.get('h', 0) for bar in minute_bars if bar.get('h', 0) > 0]
    lows = [bar.get('l', 0) for bar in minute_bars if bar.get('l', 0) > 0]

    if not opens or not highs or not lows:
        return None

    open_price = opens[0]
    high_price = max(highs)
    low_price = min(lows)

    open_to_high = ((high_price - open_price) / open_price * 100) if open_price > 0 else 0
    low_to_high = ((high_price - low_price) / low_price * 100) if low_price > 0 else 0
    return max(open_to_high, low_to_high)

def calculate_full_metrics(minute_bars):
    """Calculate all metrics from minute bars."""
    if not minute_bars:
        return None

    opens = [bar.get('o', 0) for bar in minute_bars if bar.get('o', 0) > 0]
    highs = [bar.get('h', 0) for bar in minute_bars if bar.get('h', 0) > 0]
    lows = [bar.get('l', 0) for bar in minute_bars if bar.get('l', 0) > 0]
    closes = [bar.get('c', 0) for bar in minute_bars if bar.get('c', 0) > 0]
    volumes = [bar.get('v', 0) for bar in minute_bars]

    if not opens or not highs or not lows:
        return None

    open_price = opens[0]
    high_price = max(highs)
    low_price = min(lows)
    close_price = closes[-1] if closes else None

    open_to_high = ((high_price - open_price) / open_price * 100) if open_price > 0 else 0
    low_to_high = ((high_price - low_price) / low_price * 100) if low_price > 0 else 0
    max_move = max(open_to_high, low_to_high)

    close_change = ((close_price - open_price) / open_price * 100) if (close_price and open_price > 0) else None

    total_volume = sum(volumes)
    avg_price = sum(closes) / len(closes) if closes else 0
    dollar_volume = total_volume * avg_price

    max_bar = max(minute_bars, key=lambda b: b.get('h', 0))
    timestamp = max_bar.get('t', 0)
    max_time = datetime.fromtimestamp(timestamp / 1000)
    is_afterhours = max_time.hour >= 16

    return {
        'max_move': max_move,
        'close_change': close_change,
        'volume': total_volume,
        'dollar_volume': dollar_volume,
        'is_afterhours': is_afterhours,
        'minute_bars': minute_bars
    }

def find_threshold_timestamp(minute_bars, threshold_pct=35.0):
    """Find first timestamp where move exceeded threshold."""
    if not minute_bars:
        return None

    bars = sorted(minute_bars, key=lambda b: b.get('t', 0))
    open_price = bars[0].get('o', 0)
    if open_price <= 0:
        return None

    running_low = open_price

    for bar in bars:
        timestamp = bar.get('t', 0)
        high = bar.get('h', 0)
        low = bar.get('l', 0)

        if low > 0:
            running_low = min(running_low, low)
        if high <= 0:
            continue

        open_to_high_pct = ((high - open_price) / open_price) * 100
        low_to_high_pct = ((high - running_low) / running_low) * 100

        if open_to_high_pct >= threshold_pct or low_to_high_pct >= threshold_pct:
            dt = datetime.fromtimestamp(timestamp / 1000)
            return dt.strftime('%Y-%m-%d %I:%M:%S %p')

    return None

def scan_ticker_pass1(ticker):
    """Pass 1: Check if ticker has >35% move."""
    global processed_count, movers_found

    minute_bars = get_minute_bars(ticker, TARGET_DATE)

    with lock:
        processed_count += 1
        if processed_count % 500 == 0:
            print(f"Pass 1: {processed_count}/7409 ({movers_found} movers)")

    if not minute_bars:
        return None

    max_move = calculate_max_move(minute_bars)
    if max_move and max_move > MIN_MAX_MOVE:
        with lock:
            movers_found += 1
        print(f"  ✓ {ticker}: {max_move:.1f}%")
        return {'ticker': ticker, 'max_move': max_move, 'minute_bars': minute_bars}

    return None

def filter_ticker_pass2(mover):
    """Pass 2: Apply remaining filters."""
    ticker = mover['ticker']

    metrics = calculate_full_metrics(mover['minute_bars'])
    if not metrics:
        return None

    if metrics['is_afterhours']:
        return None

    market_cap = get_market_cap(ticker)
    if not market_cap or market_cap > MAX_MARKET_CAP:
        return None

    avg_volume = get_average_volume(ticker, TARGET_DATE)
    if not avg_volume:
        return None

    volume_multiple = metrics['volume'] / avg_volume
    if volume_multiple < MIN_VOLUME_MULTIPLE:
        return None

    if metrics['dollar_volume'] < MIN_DOLLAR_VOLUME:
        return None

    threshold_timestamp = find_threshold_timestamp(metrics['minute_bars'], THRESHOLD_PCT)

    print(f"  ✓✓ PASSED: {ticker} - {metrics['max_move']:.1f}% at {threshold_timestamp}, {volume_multiple:.0f}x vol")

    return {
        'ticker': ticker,
        'date': TARGET_DATE,
        'max_move_pct': round(metrics['max_move'], 2),
        'close_change_pct': round(metrics['close_change'], 2) if metrics['close_change'] else 'N/A',
        'market_cap': market_cap,
        'volume': metrics['volume'],
        'avg_volume': round(avg_volume, 0),
        'volume_multiple': round(volume_multiple, 1),
        'dollar_volume': round(metrics['dollar_volume'], 0),
        'threshold_timestamp': threshold_timestamp or 'N/A'
    }

def main():
    print(f"=== SCANNING {TARGET_DATE} WITH {MAX_WORKERS} CONCURRENT WORKERS ===")
    print()

    # Load tickers
    tickers = []
    with open(UNIQUE_TICKERS_FILE, 'r') as f:
        reader = csv.reader(f)
        for row in reader:
            if row:
                tickers.append(row[0].strip())

    print(f"Loaded {len(tickers)} tickers")
    print()

    # PASS 1: Parallel scan for movers
    print("=== PASS 1: Finding movers >35% ===")
    movers = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(scan_ticker_pass1, ticker) for ticker in tickers]

        for future in as_completed(futures):
            result = future.result()
            if result:
                movers.append(result)

    print()
    print(f"=== PASS 1 COMPLETE: {len(movers)} movers found ===")
    print()

    if not movers:
        print("No movers found")
        return

    # PASS 2: Apply remaining filters
    print(f"=== PASS 2: Filtering {len(movers)} movers ===")
    print()

    final_results = []

    with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        futures = [executor.submit(filter_ticker_pass2, mover) for mover in movers]

        for future in as_completed(futures):
            result = future.result()
            if result:
                final_results.append(result)

    print()
    print(f"=== PASS 2 COMPLETE ===")
    print()

    if final_results:
        output_file = BASE_DIR / f"{TARGET_DATE.replace('-', '')}_movers_filtered.csv"

        with open(output_file, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=[
                'ticker', 'date', 'max_move_pct', 'close_change_pct', 'market_cap',
                'volume', 'avg_volume', 'volume_multiple', 'dollar_volume', 'threshold_timestamp'
            ])
            writer.writeheader()
            writer.writerows(final_results)

        print(f"✓✓✓ FOUND {len(final_results)} MOVERS ✓✓✓")
        print(f"✓ Saved to: {output_file.name}")
        print()
        print("=" * 90)
        for r in sorted(final_results, key=lambda x: x['max_move_pct'], reverse=True):
            print(f"{r['ticker']:6s} | {r['max_move_pct']:6.1f}% | {r['volume_multiple']:5.0f}x vol | ${r['dollar_volume']/1e6:6.1f}M | {r['threshold_timestamp']}")
        print("=" * 90)
    else:
        print(f"No movers passed all filters (found {len(movers)} with >35% move)")

if __name__ == "__main__":
    main()
