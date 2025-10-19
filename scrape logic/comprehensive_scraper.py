#!/usr/bin/env python3
"""
Comprehensive scraper for Discord mentions from July 2024 to October 2025.
Applies all filters inline and saves results with threshold timestamps.
Resumable with progress tracking.
"""

import csv
import os
import json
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

# Filter constants
MIN_MAX_MOVE = 35.0
MAX_MARKET_CAP = 200_000_000
MIN_VOLUME_MULTIPLE = 30.0
MIN_DOLLAR_VOLUME = 75_000_000
THRESHOLD_PCT = 35.0
MAX_WORKERS = 20

# Progress tracking
PROGRESS_FILE = BASE_DIR / "comprehensive_scraper_progress.json"
OUTPUT_FILE = BASE_DIR / "filtered_movers_full_history.csv"
DISCORD_MENTIONS_FILE = BASE_DIR / "discord_ticker_mentions.csv"

lock = threading.Lock()
processed_count = 0
passed_count = 0

def load_progress():
    """Load progress from file."""
    if PROGRESS_FILE.exists():
        with open(PROGRESS_FILE, 'r') as f:
            return json.load(f)
    return {'processed': set(), 'results': []}

def save_progress(processed, results):
    """Save progress to file."""
    with open(PROGRESS_FILE, 'w') as f:
        json.dump({
            'processed': list(processed),
            'results': results
        }, f)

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

def calculate_metrics(minute_bars):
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

def process_ticker_date(ticker, date, processed_set):
    """Process a ticker+date pair and apply all filters."""
    global processed_count, passed_count

    key = f"{ticker}_{date}"

    # Skip if already processed
    if key in processed_set:
        return None

    # Get minute bars
    minute_bars = get_minute_bars(ticker, date)

    with lock:
        processed_count += 1
        if processed_count % 500 == 0:
            print(f"Progress: {processed_count}/16032 ({passed_count} passed)")

    if not minute_bars:
        with lock:
            processed_set.add(key)
        return None

    # Calculate metrics
    metrics = calculate_metrics(minute_bars)
    if not metrics:
        with lock:
            processed_set.add(key)
        return None

    # Filter 1: Max move > 35%
    if metrics['max_move'] <= MIN_MAX_MOVE:
        with lock:
            processed_set.add(key)
        return None

    # Filter 2: No afterhours
    if metrics['is_afterhours']:
        with lock:
            processed_set.add(key)
        return None

    # Filter 3: Market cap < $200M
    market_cap = get_market_cap(ticker)
    if not market_cap or market_cap > MAX_MARKET_CAP:
        with lock:
            processed_set.add(key)
        return None

    # Filter 4: Volume multiple > 30x
    avg_volume = get_average_volume(ticker, date)
    if not avg_volume:
        with lock:
            processed_set.add(key)
        return None

    volume_multiple = metrics['volume'] / avg_volume
    if volume_multiple < MIN_VOLUME_MULTIPLE:
        with lock:
            processed_set.add(key)
        return None

    # Filter 5: Dollar volume > $75M
    if metrics['dollar_volume'] < MIN_DOLLAR_VOLUME:
        with lock:
            processed_set.add(key)
        return None

    # Get threshold timestamp
    threshold_timestamp = find_threshold_timestamp(metrics['minute_bars'], THRESHOLD_PCT)

    # PASSED ALL FILTERS
    with lock:
        passed_count += 1
        processed_set.add(key)

    print(f"  ✓ PASSED: {ticker} on {date} - {metrics['max_move']:.1f}% at {threshold_timestamp}, {volume_multiple:.0f}x vol")

    return {
        'ticker': ticker,
        'date': date,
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
    print("=== COMPREHENSIVE SCRAPER: July 2024 - October 2025 ===")
    print()

    # Load progress
    progress_data = load_progress()
    processed_set = set(progress_data.get('processed', []))
    results = progress_data.get('results', [])

    print(f"Resuming from previous run: {len(processed_set)} already processed, {len(results)} passed filters")
    print()

    # Load Discord mentions
    mentions = []
    with open(DISCORD_MENTIONS_FILE, 'r') as f:
        reader = csv.DictReader(f)
        for row in reader:
            ticker = row['ticker'].strip()
            date = row['date'].strip()
            mentions.append((ticker, date))

    print(f"Loaded {len(mentions)} Discord mentions")
    print()

    # Filter to unprocessed mentions
    unprocessed = [(t, d) for t, d in mentions if f"{t}_{d}" not in processed_set]
    print(f"Processing {len(unprocessed)} unprocessed mentions")
    print()

    if not unprocessed:
        print("All mentions already processed!")
        print(f"Total passed: {len(results)}")
        return

    # Process in parallel
    global processed_count, passed_count
    processed_count = len(processed_set)
    passed_count = len(results)

    batch_size = 1000  # Save progress every 1000 mentions
    batches = [unprocessed[i:i + batch_size] for i in range(0, len(unprocessed), batch_size)]

    for batch_num, batch in enumerate(batches):
        print(f"=== Processing batch {batch_num + 1}/{len(batches)} ({len(batch)} mentions) ===")

        with ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
            futures = [executor.submit(process_ticker_date, ticker, date, processed_set)
                      for ticker, date in batch]

            for future in as_completed(futures):
                result = future.result()
                if result:
                    results.append(result)

        # Save progress after each batch
        save_progress(processed_set, results)
        print(f"✓ Batch {batch_num + 1} complete. Saved progress.")
        print()

    # Final save and export
    print(f"=== PROCESSING COMPLETE ===")
    print(f"Total processed: {len(processed_set)}")
    print(f"Total passed: {len(results)}")
    print()

    if results:
        # Sort by date and max move
        results.sort(key=lambda x: (x['date'], -x['max_move_pct']))

        # Save to CSV
        with open(OUTPUT_FILE, 'w', newline='') as f:
            writer = csv.DictWriter(f, fieldnames=[
                'ticker', 'date', 'max_move_pct', 'close_change_pct', 'market_cap',
                'volume', 'avg_volume', 'volume_multiple', 'dollar_volume', 'threshold_timestamp'
            ])
            writer.writeheader()
            writer.writerows(results)

        print(f"✓✓✓ SAVED {len(results)} FILTERED MOVERS ✓✓✓")
        print(f"✓ Output: filtered_movers_full_history.csv")
        print()
        print("Sample results:")
        print("=" * 100)
        for r in results[:10]:
            print(f"{r['date']} | {r['ticker']:6s} | {r['max_move_pct']:6.1f}% | {r['volume_multiple']:5.0f}x vol | {r['threshold_timestamp']}")
        print("=" * 100)
        if len(results) > 10:
            print(f"... and {len(results) - 10} more")
    else:
        print("No movers passed all filters")

    # Clean up progress file
    if PROGRESS_FILE.exists():
        PROGRESS_FILE.unlink()
        print("✓ Cleaned up progress file")

if __name__ == "__main__":
    main()
