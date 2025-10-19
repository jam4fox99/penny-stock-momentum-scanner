# Penny Stock Momentum Scanner & Locate Price Tracker

## Project Objective

Build an automated system that **continuously monitors** the market throughout the trading day to identify high-momentum penny stocks in real-time. Once a stock meets our strict criteria, the system immediately begins tracking its locate prices for predictive modeling. The goal is to create a real-time data pipeline that:

1. **Continuously scans** all tickers for explosive intraday momentum
2. **Instantly detects** when any stock crosses our thresholds
3. **Triggers locate tracking** only for qualified stocks (via DAS Trader API)
4. Builds a historical dataset for machine learning models
5. Predicts optimal short entry points based on locate fee patterns

## Real-Time Monitoring System

### Continuous Scanning (4:00 AM - 8:00 PM EST)

The system operates on a **continuous loop** throughout the trading day:

```
CONTINUOUS MONITORING LOOP:
├── Every 1-5 minutes: Scan entire ticker universe
├── Check each ticker against criteria
├── When ticker qualifies → Trigger locate tracking
└── Continue monitoring for new qualifiers
```

### 1. Pre-Market (4:00 AM - 9:30 AM EST)
- **Continuous Scan**: Check all tickers every 5 minutes
- **Early Detection**: Catch pre-market runners before main move
- **Volume Monitoring**: Track unusual volume spikes
- **Alert Queue**: Build list of stocks approaching thresholds

### 2. Market Hours (9:30 AM - 4:00 PM EST)
- **High-Frequency Scanning**: Check tickers every 1-2 minutes
- **Instant Detection**: When ANY stock hits ALL criteria:
  - Max move > 35%
  - Market cap < $200M
  - Volume multiple > 30x
  - Dollar volume > $75M
  - No afterhours spike
- **Immediate Action**: Upon detection:
  1. Add to qualified list with exact threshold timestamp
  2. **START locate price tracking** (DAS API - to be implemented)
  3. Begin collecting locate prices every 30-60 minutes
  4. Continue monitoring locate fees until market close

### 3. Post-Market (4:00 PM - 8:00 PM EST)
- **Reduced Frequency**: Scan every 10-15 minutes
- **Final Checks**: Catch any late-day movers
- **Data Processing**: Compile day's results
- **Locate Tracking**: Continue for already-qualified stocks

## Filtering Criteria

All qualifying stocks must meet these strict criteria:

| Filter | Threshold | Rationale |
|--------|-----------|-----------|
| **Max Intraday Move** | > 35% | Significant momentum for profitable shorts |
| **Market Cap** | < $200M | Small-cap stocks with higher volatility |
| **Volume Multiple** | ≥ 30x average | Extreme abnormal volume indicating real catalyst |
| **Dollar Volume** | ≥ $75M | Sufficient liquidity for position management |
| **Timing** | No afterhours spikes | Only tradeable hours (premarket + regular) |
| **Close Change** | > 0% | Gainers only (learned from Discord patterns) |

## Data Collection Pipeline

```
1. CONTINUOUS DETECTION PHASE (Running All Day)
   ├── Polygon.io API → Minute bars (every 1-5 min)
   ├── Apply 6-layer filter cascade to ALL tickers
   ├── Real-time monitoring for threshold crossings
   └── Output: Trigger locate tracking when qualified

2. LOCATE TRACKING PHASE (Triggered Per Stock)
   ├── ONLY starts when stock meets ALL criteria
   ├── DAS Trader API → Locate prices (to be implemented)
   ├── Collection schedule after trigger:
   │   ├── Immediate: First locate price at detection
   │   ├── Every 30 min: Track fee progression
   │   └── Until close: Continue monitoring
   └── Track: Initial fee, availability, change rate

3. STORAGE PHASE (Real-Time)
   ├── Detection data: Timestamp, price at trigger, volume
   ├── Locate data: Fee history, availability changes
   ├── CSV: Immediate storage for analysis
   └── Database: Time-series storage (planned)
```

### Key Point: Event-Driven Architecture

**The system does NOT track locate prices for all stocks!**

- **Continuous Monitoring**: Always scanning ~7,400 tickers
- **Selective Tracking**: Only ~5-10 stocks per day meet criteria
- **Efficient Resource Use**: DAS API calls only for qualified stocks
- **Cost Effective**: Minimize unnecessary locate data requests

## Technical Implementation

### Current Components

1. **`comprehensive_scraper.py`**
   - Processes historical Discord mentions
   - Applies all 6 filters with parallel processing
   - Outputs: 785 validated movers (July 2024 - Oct 2025)

2. **`scan_oct13_movers_parallel.py`**
   - Daily scanner template
   - 20 concurrent workers for speed
   - Two-pass approach: rough filter → detailed analysis

3. **`intraday_movers.py`**
   - Original detection algorithm
   - 40% threshold with volume distribution checks
   - Includes pre-market data

### Future Components (To Build)

1. **Continuous Monitor Service**
   - Runs 24/7 during market hours
   - Scans entire ticker universe every 1-5 minutes
   - Instant detection of threshold crossings
   - Maintains list of qualified stocks

2. **Locate Price Tracker** (DAS API Integration)
   - **Triggered automatically** when stock qualifies
   - Starts tracking immediately upon detection
   - Collects locate prices every 30-60 minutes
   - Continues until market close
   - Handles errors and retries

3. **Database System**
   - PostgreSQL/SQLite for time-series data
   - Two tables: `detections` and `locate_prices`
   - Linked by ticker + detection timestamp
   - Optimized for ML feature extraction

4. **Real-time Dashboard**
   - Shows stocks currently being monitored
   - Displays when each stock qualified
   - Live locate price updates
   - Alert system for significant changes

## Model Training Goals

### Features to Collect
- **Price Metrics**: Open, high, low, close, VWAP
- **Volume Metrics**: Minute volume, cumulative volume, volume rate
- **Locate Metrics**: Initial fee, fee progression, availability changes
- **Time Features**: Time since open, time to threshold, time of day
- **Market Context**: SPY movement, sector performance, VIX level

### Prediction Targets
1. **Locate Fee Trajectory**: Will fees increase/decrease?
2. **Optimal Entry Time**: When are fees most favorable?
3. **Risk Score**: Probability of squeeze or fee spike
4. **Expected Return**: Projected profit based on historical patterns

## Example Workflow

Here's how the system works in practice:

```
9:30 AM: Market opens, continuous monitoring active
9:31 AM: Scanning 7,400 tickers...
9:32 AM: Scanning 7,400 tickers...
9:33 AM: Scanning 7,400 tickers...
9:34 AM: ALERT! SGBX hits all criteria:
         - Move: 47% ✓
         - Market cap: $3.1M ✓
         - Volume: 206x average ✓
         - Dollar volume: $454M ✓
         - Timing: Regular hours ✓
         → START TRACKING SGBX LOCATES

9:34 AM: [SGBX] First locate check: $0.45/share, 500K available
9:35 AM: Continue scanning other tickers...
10:04 AM: [SGBX] Second locate check: $0.65/share, 300K available
10:34 AM: [SGBX] Third locate check: $1.15/share, 150K available
10:45 AM: ALERT! ELBM hits all criteria:
         → START TRACKING ELBM LOCATES
10:45 AM: [ELBM] First locate check: $0.30/share, 1M available
11:04 AM: [SGBX] Fourth locate check: $1.85/share, 50K available
11:15 AM: [ELBM] Second locate check: $0.55/share, 750K available
...continues until market close
```

## Historical Performance

From our filtered dataset (785 movers):
- **Median move**: ~105% (massive momentum)
- **Median volume multiple**: 131x (extreme interest)
- **Success rate**: 6.1% of candidates pass all filters
- **Time to threshold**: Usually within first 2 hours
- **Average qualified stocks per day**: 5-10 (from ~7,400 monitored)

## Key Insights

1. **Volume Precedes Price**: 30x volume multiple is strong predictor
2. **Premarket Matters**: Many moves start before 9:30 AM
3. **First Hour Critical**: Most threshold crossings by 10:30 AM
4. **Locate Fees Variable**: Need data to model fee patterns

## Development Roadmap

### Phase 1: Scanner Optimization ✅
- Implement parallel processing
- Apply learned filters from Discord
- Build historical dataset

### Phase 2: Locate Price Integration (Current)
- Set up DAS Trader API access
- Build scraping infrastructure
- Create storage system

### Phase 3: Model Development
- Feature engineering
- Train predictive models
- Backtest strategies

### Phase 4: Live Trading System
- Real-time execution
- Risk management
- Performance tracking

## Configuration

All parameters are configurable in the scanner files:

```python
MIN_MAX_MOVE = 35.0          # Minimum intraday move
MAX_MARKET_CAP = 200_000_000 # Maximum market cap
MIN_VOLUME_MULTIPLE = 30.0    # Minimum volume vs average
MIN_DOLLAR_VOLUME = 75_000_000 # Minimum dollar volume
THRESHOLD_PCT = 35.0          # Alert threshold
```

## API Requirements

- **Polygon.io**: Market data (currently active)
- **DAS Trader**: Locate prices (to be integrated)
- Rate limits respected with concurrent processing

## Success Metrics

- **Scanner Accuracy**: >90% of flagged stocks are shortable
- **Locate Prediction**: Predict fee changes with >70% accuracy
- **Timing Optimization**: Enter within 10% of daily high
- **Risk Management**: Avoid >$2.00/share locate fees

## Notes

- All times in EST
- Focuses on US equities only
- Requires paid Polygon.io subscription for real-time data
- DAS Trader account needed for locate prices