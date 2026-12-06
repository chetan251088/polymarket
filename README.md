# ⚡ Polymarket BTC Scalping Bot

A speed-optimized Python trading bot for Polymarket prediction markets, specifically targeting **BTC price direction scalping** markets (Up/Down).

## How It Works

1. **Monitors BTC price** via Binance, Coinbase, Bybit WebSocket feeds simultaneously
2. **Detects momentum** using EMA crossovers, velocity, and volume analysis
3. **Finds edge** when Polymarket odds haven't adjusted to BTC movement yet
4. **Enters fast** with market orders on the predicted direction
5. **Exits instantly** on any reversal signal - zero hesitation
6. **AI-optimized timing** using machine learning to identify optimal entry moments and position sizing
7. **Historical pattern recognition** learning from past trades to improve future decisions

## Architecture

```
BTC Price Feeds (Binance/Coinbase/Bybit) → Price Aggregator → Direction Predictor
                                                                      ↓
Polymarket Markets (Gamma API) → Market Scanner → BTC Scalp Strategy → Risk Manager
                                                                      ↓
                                                              Order Executor → Position Tracker
                                                                      ↓
                                                              Instant Exit Engine
```

## Quick Start

### 1. Install Dependencies

```bash
cd polymarket_bot
pip install -r requirements.txt
```

### 2. Configure Environment

```bash
cp .env.example .env
# Edit .env with your settings
```

### 3. Run in Dry-Run Mode (Paper Trading)

```bash
python main.py
```

Dashboard available at **http://localhost:8080**

### 4. Run in Live Mode

```bash
# Set PRIVATE_KEY and WALLET_ADDRESS in .env first
# Set DRY_RUN=false
python main.py --live
```

## Configuration

| Variable | Default | Description |
|----------|---------|-------------|
| `PRIVATE_KEY` | - | Polygon private key for signing orders |
| `WALLET_ADDRESS` | - | Your wallet address |
| `SIGNATURE_TYPE` | 0 | 0=EOA, 1=POLY_PROXY, 2=GNOSIS_SAFE |
| `DRY_RUN` | true | Paper trading mode |
| `MAX_POSITION_SIZE` | 100 | Max USD per position |
| `MAX_TOTAL_EXPOSURE` | 500 | Max total portfolio exposure |
| `DAILY_LOSS_LIMIT` | 50 | Stop trading after this daily loss |
| `DASHBOARD_PORT` | 8080 | Dashboard web server port |
| `FLIP_SIGNAL` | false | Flip all trading signals (when strategy is consistently wrong) |
| `USE_ENSEMBLE_MODEL` | true | Use ensemble of multiple signals for better accuracy |
| `AI_OPTIMIZED_TRADING` | true | Enable AI-driven trading optimization and timing |

### Price-To-Beat Source

- `WEB_REFERENCE_SOURCE_OF_TRUTH_ONLY=true` enforces strict mode.
- In strict mode, **no entries are allowed** until web scrape returns `Price to Beat`.
- Chainlink/live fallback anchoring is disabled for entry gating in this mode.
- `WEB_REFERENCE_RETRY_INTERVAL_SECONDS` controls scrape retry cadence.
- `WEB_REFERENCE_BROWSER_FALLBACK_ENABLED=true` enables local headless browser fetch when direct HTTP scrape to `polymarket.com` times out/resets.
- Optional: set `WEB_REFERENCE_BROWSER_PATH` explicitly if auto-detect cannot find Chrome/Edge.

### Entry Blockers (Ensemble)

- `ENSEMBLE_MOMENTUM_CONFLICT_FILTER_ENABLED` controls `ensemble_model_momentum_conflict`.
- `ENSEMBLE_TIMING_WAIT_FILTER_ENABLED` controls `ensemble_timing_wait*` blockers.
- `ENSEMBLE_ENTRY_READY_REMAINING_OVERRIDE_SECONDS` lets you fix `ready_when_remaining` (for example `200`).

## Risk Management

- **5% stop-loss** on every position
- **10% take-profit** target
- **3% trailing stop** once profitable
- **5-minute max hold** time
- **Daily loss circuit breaker** ($50 default)
- **Consecutive loss reduction** - halves size after 2 losses
- **Instant exit on momentum reversal** - no hesitation

## Dashboard

Real-time web dashboard at `http://localhost:8080` showing:
- Live BTC price with direction indicator
- Daily P&L with chart
- Active positions with live P&L
- Risk status and exposure gauges
- Trade history log
- Emergency halt/resume controls

## Project Structure

```
polymarket_bot/
├── api/           # Polymarket API clients (CLOB, Gamma, WebSocket)
├── config/        # Settings and configuration
├── core/          # Main bot orchestrator
├── dashboard/     # FastAPI real-time dashboard
├── data/          # SQLite persistence
├── execution/     # Order management and instant exit
├── feeds/         # BTC price feeds (Binance, Coinbase, Bybit, Chainlink)
├── risk/          # Risk management
├── strategy/      # Trading strategies (BTC scalp primary)
├── utils/         # Logging and alerts
└── main.py        # Entry point
```

## Safety

- **Dry-run by default** - must explicitly enable live trading
- **Emergency halt** via dashboard or Ctrl+C
- **Graceful shutdown** - closes all positions on exit
- **Daily loss limit** - auto-halts trading
- **All trades logged** to SQLite for audit

## Disclaimer

This bot is for educational purposes. Trading on prediction markets involves risk. Use at your own risk. Always start with dry-run mode and small position sizes.
