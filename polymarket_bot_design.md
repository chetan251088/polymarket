# Polymarket Realtime Trading Bot - Design Plan

## Overview

A **speed-optimized** Python trading bot for Polymarket prediction markets, specifically targeting **BTC price direction scalping** markets. These markets resolve based on whether BTC price is Up or Down at the end of a time range, using Chainlink BTC/USD data as the resolution source.

**Core Edge**: Monitor BTC price via multiple ultra-fast data sources (Chainlink, Binance WS, Coinbase WS) and predict short-term direction faster than Polymarket odds adjust. Enter positions early, exit immediately when odds turn against us.

**Key Principles**:
- **Speed is everything** - sub-second data processing and order execution
- **Quick scalps** - enter fast, exit faster when wrong
- **No hesitation on exits** - aggressive stop-losses, instant cash-out on reversal
- **Multiple BTC price feeds** for redundancy and speed advantage

## Architecture

```mermaid
graph TB
    subgraph BTC Price Feeds - Speed Critical
        BINANCE[Binance WS - BTC/USDT]
        COINBASE[Coinbase WS - BTC/USD]
        CHAINLINK[Chainlink BTC/USD Stream]
        BYBIT[Bybit WS - BTC/USDT]
    end

    subgraph Polymarket Data
        CLOB_WS[CLOB WebSocket - Orderbook]
        GAMMA[Gamma API - Market Discovery]
        RTDS[RTDS WS - Live Prices]
    end

    subgraph Speed Engine
        AGG[Price Aggregator - Median]
        PREDICT[Direction Predictor]
        MOMENTUM[Momentum Detector]
    end

    subgraph Execution - Zero Latency
        RISK[Risk Manager]
        EXEC[Order Executor]
        EXIT[Instant Exit Engine]
        POS[Position Tracker]
    end

    subgraph Infrastructure
        DASH[Real-time Dashboard]
        LOG[Logger]
        DB[SQLite]
    end

    BINANCE --> AGG
    COINBASE --> AGG
    CHAINLINK --> AGG
    BYBIT --> AGG
    AGG --> PREDICT
    AGG --> MOMENTUM
    PREDICT --> RISK
    MOMENTUM --> RISK
    CLOB_WS --> EXIT
    RTDS --> EXIT
    RISK --> EXEC
    EXEC --> POS
    POS --> EXIT
    EXIT --> EXEC
    GAMMA --> POS
```

## BTC Price Feed Strategy - The Speed Edge

The key insight: Polymarket BTC Up/Down markets resolve based on **Chainlink BTC/USD**. But Chainlink updates are slightly delayed compared to exchange prices. By monitoring **Binance, Coinbase, Bybit WebSocket feeds** simultaneously, we can detect BTC price movements **before** Polymarket odds adjust.

```mermaid
sequenceDiagram
    participant Binance
    participant Bot
    participant Polymarket
    participant Chainlink

    Note over Binance,Chainlink: BTC starts moving UP
    Binance-->>Bot: Price tick +0.1% at T+0ms
    Bot->>Bot: Detect momentum UP
    Bot->>Polymarket: BUY Yes on Up market at T+50ms
    Polymarket-->>Bot: Order filled
    Note over Polymarket: Other traders notice at T+500ms
    Note over Polymarket: Odds shift - Up price rises
    Chainlink-->>Chainlink: Price updates at T+1000ms
    Bot->>Bot: Monitor - still profitable
    Note over Bot: If reversal detected...
    Bot->>Polymarket: SELL immediately - no hesitation
```

### BTC Price Sources - Priority Order

| Source | Latency | WebSocket URL | Purpose |
|--------|---------|---------------|---------|
| Binance | ~10ms | `wss://stream.binance.com:9443/ws/btcusdt@trade` | Primary - fastest, highest volume |
| Coinbase | ~20ms | `wss://ws-feed.exchange.coinbase.com` | Secondary - USD pair |
| Bybit | ~15ms | `wss://stream.bybit.com/v5/public/spot` | Tertiary - redundancy |
| Chainlink | ~1-3s | `https://data.chain.link/streams/btc-usd` | Resolution source - monitor for confirmation |

## Polymarket API Reference

### REST Endpoints

| API | Base URL | Purpose |
|-----|----------|---------|
| CLOB API | `https://clob.polymarket.com` | Order management, prices, orderbooks |
| Gamma API | `https://gamma-api.polymarket.com` | Market discovery, metadata, events |

### WebSocket Endpoints

| Service | URL | Purpose |
|---------|-----|---------|
| CLOB WebSocket | `wss://ws-subscriptions-clob.polymarket.com/ws/` | Orderbook updates, order status |
| RTDS | `wss://ws-live-data.polymarket.com` | Low-latency live price data |

### Authentication Flow

1. Private key on Polygon mainnet - chain_id = 137
2. Derive API credentials using `client.derive_api_key()`
3. Reinitialize client with creds, signature_type, and funder address
4. Signature types: EOA = 0, POLY_PROXY = 1, GNOSIS_SAFE = 2

### Data Model

- **Event**: Top-level container - e.g. Will X happen?
- **Market**: Individual tradeable outcome within an event
- **Outcomes**: Binary Yes/No with prices = implied probabilities
- **Prices**: 0.00 to 1.00 where price = implied probability

### Fee Structure

- Maker fee: 0 bps
- Taker fee: 0 bps
- Zero fees on all trades

## Project Structure

```
polymarket_bot/
├── config/
│   ├── __init__.py
│   ├── settings.py              # Bot configuration and constants
│   └── .env.example             # Environment variable template
├── core/
│   ├── __init__.py
│   ├── bot.py                   # Main bot orchestrator
│   ├── scheduler.py             # Task scheduling and loop management
│   └── state.py                 # Global state management
├── api/
│   ├── __init__.py
│   ├── clob_client.py           # CLOB REST API wrapper
│   ├── gamma_client.py          # Gamma API wrapper for market discovery
│   ├── websocket_handler.py     # Polymarket WebSocket connection manager
│   └── auth.py                  # Authentication and credential management
├── feeds/
│   ├── __init__.py
│   ├── price_aggregator.py      # Aggregates BTC price from multiple sources
│   ├── binance_feed.py          # Binance BTC/USDT WebSocket feed
│   ├── coinbase_feed.py         # Coinbase BTC/USD WebSocket feed
│   ├── bybit_feed.py            # Bybit BTC/USDT WebSocket feed
│   └── chainlink_feed.py        # Chainlink BTC/USD data stream monitor
├── strategy/
│   ├── __init__.py
│   ├── market_scanner.py        # Scans for active BTC Up/Down markets
│   ├── signal_engine.py         # Generates buy/sell signals
│   ├── direction_predictor.py   # Predicts BTC short-term direction
│   ├── momentum_detector.py     # Detects BTC momentum shifts
│   └── strategies/
│       ├── __init__.py
│       ├── btc_scalp.py         # Primary: BTC direction scalping
│       ├── momentum.py          # Price momentum strategy
│       ├── mean_reversion.py    # Mean reversion on extreme prices
│       └── arbitrage.py         # Cross-market arbitrage
├── risk/
│   ├── __init__.py
│   ├── risk_manager.py          # Position sizing, exposure limits
│   ├── portfolio.py             # Portfolio tracking and P&L
│   └── stop_loss.py             # Stop-loss and take-profit management
├── execution/
│   ├── __init__.py
│   ├── order_manager.py         # Order creation, submission, tracking
│   ├── position_tracker.py      # Track open positions and fills
│   ├── instant_exit.py          # Zero-hesitation exit engine
│   └── order_types.py           # Order type definitions
├── data/
│   ├── __init__.py
│   ├── market_store.py          # In-memory market data cache
│   ├── price_history.py         # Historical price tracking
│   └── database.py              # SQLite persistence layer
├── utils/
│   ├── __init__.py
│   ├── logger.py                # Structured logging
│   ├── alerts.py                # Telegram/Discord alerting
│   └── helpers.py               # Utility functions
├── dashboard/
│   ├── __init__.py
│   ├── app.py                   # FastAPI web server for dashboard
│   ├── ws_server.py             # WebSocket server pushing live updates to browser
│   ├── static/
│   │   ├── css/
│   │   │   └── dashboard.css    # Dashboard styles
│   │   └── js/
│   │       └── dashboard.js     # Real-time charts and table updates
│   └── templates/
│       └── index.html           # Main dashboard HTML page
├── tests/
│   ├── __init__.py
│   ├── test_api.py
│   ├── test_strategy.py
│   ├── test_risk.py
│   └── test_execution.py
├── main.py                      # Entry point
├── requirements.txt
├── .env
└── README.md
```

## Module Design Details

### 1. Configuration Module - `config/settings.py`

```python
# Key configuration parameters
POLYMARKET_CONFIG = {
    "clob_url": "https://clob.polymarket.com",
    "gamma_url": "https://gamma-api.polymarket.com",
    "ws_clob_url": "wss://ws-subscriptions-clob.polymarket.com/ws/",
    "ws_rtds_url": "wss://ws-live-data.polymarket.com",
    "chain_id": 137,  # Polygon mainnet
}

RISK_CONFIG = {
    "max_position_size_usd": 100,       # Max per single position
    "max_total_exposure_usd": 500,      # Max total portfolio exposure
    "max_positions": 5,                  # Max concurrent positions (fewer = faster)
    "stop_loss_pct": 0.05,              # 5% stop loss - TIGHT for scalping
    "take_profit_pct": 0.10,            # 10% take profit - quick exits
    "max_daily_loss_usd": 50,           # Daily loss limit - stop trading
    "min_liquidity_usd": 1000,          # Min market liquidity to trade
    "max_slippage_pct": 0.02,           # 2% max slippage
    "exit_on_any_reversal": True,       # Exit immediately on reversal signal
    "trailing_stop_pct": 0.03,          # 3% trailing stop
    "time_stop_seconds_before_resolution": 60,  # Exit 60s before resolution
}

SCALP_CONFIG = {
    "btc_momentum_threshold_pct": 0.05,  # 0.05% BTC move to trigger
    "btc_momentum_window_seconds": 10,   # Window to detect momentum
    "min_edge_pct": 0.03,               # 3% min edge vs current odds
    "max_hold_seconds": 300,             # Max 5 min hold time
    "ema_fast_seconds": 5,               # Fast EMA period
    "ema_slow_seconds": 15,              # Slow EMA period
    "signal_confidence_threshold": 0.7,  # Min confidence to trade
    "use_market_orders": True,           # Market orders for speed
    "pre_compute_exit_orders": True,     # Pre-compute exits for instant fire
}

STRATEGY_CONFIG = {
    "scan_interval_seconds": 10,         # Scan every 10s for new markets
    "min_volume_24h": 5000,              # Min 24h volume
    "min_probability_edge": 0.03,        # 3% minimum edge required
    "momentum_lookback_seconds": 30,     # Short lookback for scalping
    "price_feed_sources": ["binance", "coinbase", "bybit", "chainlink"],
}
```

### 2. API Client - `api/clob_client.py`

Wraps the `py-clob-client` SDK:
- Initialize with private key and derive API credentials
- Methods: `get_markets()`, `get_orderbook()`, `get_price()`, `place_order()`, `cancel_order()`, `get_open_orders()`, `get_trades()`
- Automatic retry with exponential backoff
- Rate limiting compliance

### 3. WebSocket Handler - `api/websocket_handler.py`

```mermaid
sequenceDiagram
    participant Bot
    participant WSHandler
    participant CLOB_WS
    participant RTDS_WS

    Bot->>WSHandler: connect
    WSHandler->>CLOB_WS: subscribe orderbook updates
    WSHandler->>RTDS_WS: subscribe price feeds
    
    loop Real-time Data
        CLOB_WS-->>WSHandler: orderbook delta
        WSHandler-->>Bot: on_orderbook_update callback
        RTDS_WS-->>WSHandler: price tick
        WSHandler-->>Bot: on_price_update callback
    end

    Bot->>WSHandler: subscribe to new market
    WSHandler->>CLOB_WS: add subscription
```

Features:
- Auto-reconnect with exponential backoff
- Heartbeat/ping-pong management
- Subscription management for multiple markets
- Message queue for processing
- Connection health monitoring

### 4. Market Scanner - `strategy/market_scanner.py`

Scans Gamma API for tradeable opportunities:
- Fetch active events: `GET /events?active=true&closed=false`
- Filter by volume, liquidity, and time to resolution
- Track price movements and detect anomalies
- Maintain a watchlist of high-potential markets
- Score markets by opportunity quality

### 5. BTC Price Aggregator - `feeds/price_aggregator.py`

The heart of the speed advantage. Connects to multiple exchange WebSockets simultaneously:

```python
# Pseudo-architecture
class PriceAggregator:
    # Maintains latest BTC price from each source
    # Calculates median price (resistant to single-source anomalies)
    # Tracks price velocity (rate of change per second)
    # Tracks momentum (acceleration of price change)
    # Emits events: PRICE_TICK, MOMENTUM_SHIFT, DIRECTION_CHANGE
```

**Speed optimizations:**
- All feeds run in separate asyncio tasks
- Price updates processed in <1ms
- Ring buffer for last 60 seconds of ticks (no GC pressure)
- Pre-computed moving averages updated incrementally

### 6. Direction Predictor - `strategy/direction_predictor.py`

Predicts BTC short-term direction using multiple signals:

```mermaid
flowchart LR
    VWAP[VWAP Trend] --> VOTE[Voting Engine]
    EMA[EMA Crossover 5s/15s] --> VOTE
    MOM[Momentum Score] --> VOTE
    VOL[Volume Imbalance] --> VOTE
    SPREAD[Bid-Ask Spread Change] --> VOTE
    VOTE --> DIRECTION{Direction Signal}
    DIRECTION -->|Strong UP| BUY_YES[Buy Yes on Up Market]
    DIRECTION -->|Strong DOWN| BUY_NO[Buy Yes on Down Market]
    DIRECTION -->|Weak/Neutral| WAIT[No Trade]
```

**Indicators used (all computed in real-time):**
- **EMA Crossover**: 5-second vs 15-second exponential moving average
- **Momentum Score**: Rate of price change over last 10 seconds
- **Volume Imbalance**: Buy vs sell volume ratio from Binance trades
- **VWAP Deviation**: Current price vs volume-weighted average price
- **Bid-Ask Spread**: Widening spread = uncertainty, narrowing = conviction
- **Tick Direction**: Ratio of upticks vs downticks in last N trades

**Signal strength**: Each indicator votes UP/DOWN/NEUTRAL with a weight. Combined score must exceed threshold to trigger trade.

### 7. BTC Scalp Strategy - `strategy/strategies/btc_scalp.py`

The primary money-making strategy:

```mermaid
flowchart TD
    START[BTC Price Tick] --> DETECT{Momentum Detected?}
    DETECT -->|No| START
    DETECT -->|Yes - UP| FIND_MKT[Find Active Up/Down Market]
    DETECT -->|Yes - DOWN| FIND_MKT
    FIND_MKT --> CHECK_ODDS{Current Odds Favorable?}
    CHECK_ODDS -->|No - already priced in| START
    CHECK_ODDS -->|Yes - edge exists| RISK_CHK[Risk Check]
    RISK_CHK --> ENTER[Enter Position - Market Order for Speed]
    ENTER --> MONITOR[Monitor Every Tick]
    MONITOR --> REVERSAL{BTC Reversing?}
    REVERSAL -->|Yes| EXIT_NOW[EXIT IMMEDIATELY - No Hesitation]
    REVERSAL -->|No| PROFIT{Hit Profit Target?}
    PROFIT -->|Yes| EXIT_PROFIT[Take Profit]
    PROFIT -->|No| TIME{Time Limit Hit?}
    TIME -->|Yes| EXIT_TIME[Exit - Avoid Resolution Risk]
    TIME -->|No| MONITOR
```

**Entry conditions:**
- BTC momentum detected (price moving >0.05% in <10 seconds)
- Polymarket odds haven't fully adjusted yet (edge > 3%)
- Sufficient liquidity in the orderbook
- No existing position in same direction

**Exit conditions (ANY triggers immediate exit):**
- BTC momentum reverses (even slightly)
- Position P&L drops below -5% (tight stop-loss)
- Position P&L reaches +10% (take profit)
- 60 seconds before market resolution (avoid resolution risk)
- Orderbook liquidity drops below threshold

### 8. Instant Exit Engine - `execution/instant_exit.py`

**The most critical module** - when odds turn against us, exit with ZERO hesitation:

```python
class InstantExitEngine:
    # Runs on EVERY price tick - not on a timer
    # Pre-computes exit orders so they can fire instantly
    # Uses market orders for exits (speed > price)
    # Monitors both BTC price AND Polymarket odds simultaneously
    # If EITHER reverses, exit immediately
```

**Exit triggers (checked every tick):**
1. **BTC Price Reversal**: If BTC price moves against our bet direction by any amount after initial momentum fades
2. **Polymarket Odds Reversal**: If our position's price drops by >2 cents
3. **Momentum Death**: If momentum score drops below threshold
4. **Trailing Stop**: Dynamic trailing stop that tightens as profit increases
5. **Time Stop**: Auto-exit N seconds before market resolution

### 9. Signal Engine - `strategy/signal_engine.py`

Orchestrates all strategies and generates unified signals. For BTC scalping, the primary flow is:

1. Price Aggregator detects BTC movement
2. Direction Predictor confirms direction with high confidence
3. Market Scanner finds the right Polymarket market
4. Signal Engine checks if edge exists (odds not yet adjusted)
5. Risk Manager approves the trade
6. Order Executor fires immediately

Secondary strategies (lower priority):
- **Momentum**: General prediction market momentum plays
- **Mean Reversion**: Extreme odds that are likely to revert
- **Arbitrage**: Yes + No price discrepancies

### 7. Risk Manager - `risk/risk_manager.py`

```mermaid
flowchart TD
    SIGNAL[Trading Signal] --> CHECK1{Position size within limits?}
    CHECK1 -->|No| REJECT[Reject Trade]
    CHECK1 -->|Yes| CHECK2{Total exposure within limits?}
    CHECK2 -->|No| REJECT
    CHECK2 -->|Yes| CHECK3{Daily loss limit OK?}
    CHECK3 -->|No| HALT[Halt Trading]
    CHECK3 -->|Yes| CHECK4{Sufficient liquidity?}
    CHECK4 -->|No| REJECT
    CHECK4 -->|Yes| CHECK5{Slippage acceptable?}
    CHECK5 -->|No| REDUCE[Reduce Size]
    CHECK5 -->|Yes| SIZE[Calculate Position Size]
    REDUCE --> SIZE
    SIZE --> APPROVE[Approve Trade]
```

Risk controls:
- **Position sizing**: Kelly criterion or fixed fractional
- **Exposure limits**: Max per market, max total, max correlated
- **Stop-loss**: Automatic stop-loss orders on all positions
- **Take-profit**: Automatic profit-taking at targets
- **Daily loss limit**: Stop trading if daily loss exceeds threshold
- **Drawdown protection**: Reduce size after consecutive losses
- **Correlation check**: Avoid concentrated bets on correlated outcomes
- **Liquidity check**: Ensure sufficient orderbook depth before trading

### 8. Order Executor - `execution/order_manager.py`

- Create signed orders using py-clob-client
- Support GTC (Good-Til-Cancelled) order type
- Smart order routing - limit vs market orders
- Order status tracking via WebSocket
- Partial fill handling
- Order cancellation management

### 9. Position Tracker - `execution/position_tracker.py`

- Track all open positions with entry price, size, P&L
- Real-time mark-to-market using WebSocket prices
- Track realized and unrealized P&L
- Position aging and time-based exits
- Portfolio-level metrics

### 10. Data Persistence - `data/database.py`

SQLite database for:
- Trade history and execution logs
- P&L tracking over time
- Market snapshots for analysis
- Strategy performance metrics
- Configuration state

### 11. Real-Time Web Dashboard - `dashboard/`

A FastAPI-based web dashboard accessible at `http://localhost:8080` providing real-time monitoring.

#### Dashboard Features

```mermaid
graph LR
    subgraph Backend
        BOT[Trading Bot] -->|events| QUEUE[Event Queue]
        QUEUE --> WS_SRV[WS Server]
        BOT -->|state| API[REST API]
    end

    subgraph Frontend
        WS_SRV -->|live updates| BROWSER[Browser Dashboard]
        API -->|initial load| BROWSER
    end
```

**Pages/Panels:**

1. **Portfolio Overview Panel**
   - Total P&L (realized + unrealized) with chart
   - Current balance and exposure
   - Win rate and Sharpe ratio
   - Daily/weekly/monthly performance

2. **Active Positions Panel**
   - Table of all open positions with live P&L
   - Entry price, current price, size, unrealized P&L
   - Stop-loss and take-profit levels
   - One-click close position button

3. **Market Scanner Panel**
   - Live list of markets being monitored
   - Current prices and volume
   - Signal strength indicators
   - Opportunity scores

4. **Trade History Panel**
   - Complete trade log with filters
   - Entry/exit prices, P&L per trade
   - Strategy attribution

5. **Risk Dashboard Panel**
   - Current exposure vs limits (gauge charts)
   - Daily loss tracking vs limit
   - Position concentration heatmap
   - Drawdown chart

6. **Live Order Book Panel**
   - Real-time orderbook visualization for selected market
   - Bid/ask spread display
   - Depth chart

7. **Bot Controls Panel**
   - Start/Stop/Pause bot
   - Emergency kill switch
   - Toggle dry-run mode
   - Adjust risk parameters live

**Tech Stack:**
- **Backend**: FastAPI with WebSocket support
- **Frontend**: Vanilla JS + Chart.js for charts, no heavy framework needed
- **Real-time**: Server-sent WebSocket pushes from bot event queue
- **Styling**: Tailwind CSS or custom dark theme CSS

**Data Flow:**
- Bot emits events (trade, price_update, signal, error) to an async queue
- Dashboard WS server consumes queue and broadcasts to connected browsers
- REST endpoints serve historical data and current state on page load
- Browser reconnects automatically on disconnect

### 12. Alerting - `utils/alerts.py`

- Telegram bot notifications for trades, P&L, errors
- Discord webhook support
- Alert levels: INFO, WARNING, CRITICAL
- Daily summary reports

## Bot Lifecycle Flow

```mermaid
flowchart TD
    START[Start Bot] --> INIT[Initialize Config + Auth]
    INIT --> CONNECT_PM[Connect Polymarket WebSockets]
    CONNECT_PM --> CONNECT_BTC[Connect BTC Price Feeds - Binance/Coinbase/Bybit]
    CONNECT_BTC --> SCAN[Find Active BTC Up/Down Markets]
    SCAN --> SUBSCRIBE[Subscribe to Market Orderbooks]
    
    SUBSCRIBE --> TICK_LOOP{BTC Price Tick}
    
    TICK_LOOP --> AGG[Aggregate Price from All Feeds]
    AGG --> PREDICT[Run Direction Predictor]
    PREDICT --> MOMENTUM{Strong Momentum?}
    
    MOMENTUM -->|No| TICK_LOOP
    MOMENTUM -->|Yes| EDGE{Edge vs Current Odds?}
    
    EDGE -->|No edge - already priced in| TICK_LOOP
    EDGE -->|Edge exists| RISK_CHECK[Risk Check]
    
    RISK_CHECK --> APPROVED{Approved?}
    APPROVED -->|No| TICK_LOOP
    APPROVED -->|Yes| EXECUTE[Fire Market Order INSTANTLY]
    
    EXECUTE --> TRACK[Track Position]
    TRACK --> EXIT_MONITOR[Instant Exit Monitor - Every Tick]
    
    EXIT_MONITOR --> REVERSAL{BTC Reversing?}
    REVERSAL -->|Yes| EXIT_NOW[EXIT NOW - Zero Hesitation]
    REVERSAL -->|No| SL{Stop Loss Hit?}
    SL -->|Yes| EXIT_NOW
    SL -->|No| TP{Take Profit Hit?}
    TP -->|Yes| EXIT_NOW
    TP -->|No| TIME{Time Stop?}
    TIME -->|Yes| EXIT_NOW
    TIME -->|No| EXIT_MONITOR
    
    EXIT_NOW --> LOG[Log Trade + P&L]
    LOG --> TICK_LOOP
    
    TICK_LOOP --> RESCAN{Rescan Markets Every 10s}
    RESCAN -->|Yes| SCAN
    RESCAN -->|No| TICK_LOOP
```

## Speed Optimization Techniques

1. **asyncio everywhere** - No blocking calls, pure async I/O
2. **orjson** for JSON parsing - 10x faster than stdlib json
3. **Pre-computed exit orders** - Exit orders ready to fire before entry
4. **Ring buffers** for price history - No memory allocation during trading
5. **Incremental indicator updates** - EMAs updated per tick, not recalculated
6. **Connection pooling** - Reuse HTTP connections for REST calls
7. **Minimal logging in hot path** - Log async, don't block on I/O
8. **Single event loop** - All WebSockets share one asyncio loop
9. **Market orders for exits** - Speed over price when exiting

## Key Dependencies

```
py-clob-client          # Official Polymarket CLOB Python client
websockets              # WebSocket client library (all WS connections)
aiohttp                 # Async HTTP client
python-dotenv           # Environment variable management
sqlalchemy              # Database ORM
aiosqlite               # Async SQLite driver
numpy                   # Numerical computations (fast arrays)
asyncio                 # Async event loop
structlog               # Structured logging
orjson                  # Fast JSON parsing (10x faster than stdlib)
python-telegram-bot     # Telegram alerts (optional)
fastapi                 # Web framework for dashboard
uvicorn                 # ASGI server for FastAPI
jinja2                  # HTML templating
aiofiles                # Async static file serving
ccxt                    # Crypto exchange library (fallback for REST calls)
```

## Environment Variables

```env
# Polymarket Authentication
PRIVATE_KEY=your_polygon_private_key
WALLET_ADDRESS=your_wallet_address
SIGNATURE_TYPE=0  # 0=EOA, 1=POLY_PROXY, 2=GNOSIS_SAFE

# Risk Parameters (override defaults)
MAX_POSITION_SIZE=100
MAX_TOTAL_EXPOSURE=500
DAILY_LOSS_LIMIT=50

# Alerts
TELEGRAM_BOT_TOKEN=optional_telegram_token
TELEGRAM_CHAT_ID=optional_chat_id

# Bot Settings
DRY_RUN=true  # Paper trading mode
LOG_LEVEL=INFO
SCAN_INTERVAL=30
```

## Safety Features

1. **Dry Run Mode**: Paper trading by default - must explicitly enable live trading
2. **Kill Switch**: Emergency stop that cancels all orders and closes positions
3. **Rate Limiting**: Respect API rate limits with built-in throttling
4. **Graceful Shutdown**: Handle SIGINT/SIGTERM to close positions cleanly
5. **Health Checks**: Monitor WebSocket connections and API availability
6. **Audit Trail**: Complete logging of all decisions and trades
7. **Max Loss Circuit Breaker**: Auto-halt if daily/weekly loss limits hit

## Implementation Priority

1. **Phase 1 - Foundation**: Config, auth, API client, basic market scanning
2. **Phase 2 - Data**: WebSocket handler, market data store, price history
3. **Phase 3 - Strategy**: Signal engine, probability analyzer, first strategy
4. **Phase 4 - Risk**: Risk manager, position sizing, stop-loss/take-profit
5. **Phase 5 - Execution**: Order manager, position tracker, P&L tracking
6. **Phase 6 - Dashboard**: FastAPI server, WebSocket push, real-time UI with charts
7. **Phase 7 - Bot**: Main orchestrator, scheduler, dry-run testing
8. **Phase 8 - Polish**: Alerts, backtesting, documentation, deployment
