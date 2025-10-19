# Scrape Logic Scripts

This folder contains all Python scripts for scraping and validating stock movers.

## File Structure

```
75% last 6 months/
├── scrape logic/              # All Python scripts (this folder)
│   ├── comprehensive_scraper.py
│   ├── scan_oct13_movers_parallel.py
│   ├── validation_gui.py
│   ├── intraday_movers.py
│   └── README.md (this file)
├── .env                       # API keys
├── discord_ticker_mentions.csv
├── unique_tickers.csv
├── filtered_movers_full_history.csv
├── filtering.md
└── validation_decisions.csv
```

## Scripts

### 1. comprehensive_scraper.py
**Purpose:** Scrape full history of Discord mentions with all filters applied

**What it does:**
- Processes all Discord mentions from July 2024 - October 2025
- Applies all 6 filters (35% move, <$200M MC, 30x volume, $75M dollar volume, no afterhours, threshold timestamps)
- Saves to `filtered_movers_full_history.csv`
- Resumable (saves progress every 1,000 mentions)

**Usage:**
```bash
cd "scrape logic"
python3 comprehensive_scraper.py
```

**Output:** `../filtered_movers_full_history.csv` (785 movers)

---

### 2. scan_oct13_movers_parallel.py
**Purpose:** Fast daily scanner for new movers

**What it does:**
- Scans all 7,409 tickers for a specific date
- Two-pass: First finds >35% movers, then applies remaining filters
- Uses 20 parallel workers for speed (~3 minutes for full scan)
- Saves results with threshold timestamps

**Usage:**
```bash
cd "scrape logic"
# Edit TARGET_DATE in the script first
python3 scan_oct13_movers_parallel.py
```

**Output:** `../{DATE}_movers_filtered.csv`

**Note:** Change `TARGET_DATE` variable in script to scan different dates

---

### 3. validation_gui.py
**Purpose:** Interactive manual validation with candlestick charts

**What it does:**
- Shows 1-minute TradingView-style candlestick charts
- Large yellow stats panel with all metrics
- Keyboard controls: ENTER=keep, DELETE=skip, arrows=navigate
- Saves decisions to `validation_decisions.csv`
- Automatically loads `filtered_movers_full_history.csv`

**Usage:**
```bash
cd "scrape logic"
python3 validation_gui.py
```

**Controls:**
- `ENTER`: Keep stock for training
- `DELETE/BACKSPACE`: Skip stock
- `←/→`: Navigate to previous/next stock
- `ESC`: Quit

---

### 4. intraday_movers.py
**Purpose:** Original intraday mover detection algorithm

**What it does:**
- Scans for intraday movers with configurable thresholds
- Real-time detection for current trading day
- Can be used for live trading

**Usage:**
```bash
cd "scrape logic"
python3 intraday_movers.py
```

## All Filters Applied

When using `comprehensive_scraper.py` or `scan_oct13_movers_parallel.py`, these filters are applied:

1. **Max Move > 35%** - Minimum intraday percentage gain
2. **Market Cap < $200M** - Small-cap penny stocks only
3. **Volume Multiple > 30x** - At least 30x average daily volume
4. **Dollar Volume > $75M** - Minimum absolute liquidity
5. **No Afterhours Spikes** - High must occur premarket or regular hours
6. **Threshold Timestamps** - Marks exact time 35% was crossed

Pass rate: ~5% (785 out of 16,032 Discord mentions)

## Requirements

All scripts automatically load environment variables from `../.env`

Required packages:
```bash
pip3 install requests matplotlib numpy
```

For GUI:
```bash
pip3 install tkinter  # Usually included with Python
```

## Path Resolution

All scripts use:
```python
BASE_DIR = Path(__file__).parent.parent
```

This automatically resolves to the parent directory (`75% last 6 months/`) regardless of where you run the script from.

**Data files location:** Parent directory
**Scripts location:** `scrape logic/` folder
**Output location:** Parent directory

## Quick Start

1. **Scan full history:**
   ```bash
   cd "scrape logic"
   python3 comprehensive_scraper.py
   ```

2. **Validate results manually:**
   ```bash
   python3 validation_gui.py
   ```

3. **Scan new date:**
   ```bash
   # Edit TARGET_DATE in scan_oct13_movers_parallel.py
   python3 scan_oct13_movers_parallel.py
   ```

## Notes

- All scripts are resumable (save progress incrementally)
- Rate limiting: 0.12s between API calls (respects Polygon.io limits)
- Parallel processing: 20 workers for maximum speed
- All paths are relative (no hardcoded absolute paths)
