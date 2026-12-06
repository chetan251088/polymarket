"""
Configuration settings for the Polymarket BTC Scalping Bot.
All settings loaded from environment variables with sensible defaults.
"""

import os
from dataclasses import dataclass, field
from pathlib import Path
from dotenv import load_dotenv

# Load .env from project root
_env_path = Path(__file__).resolve().parent.parent / ".env"
load_dotenv(_env_path)


def _env_bool(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "y", "on"}


@dataclass(frozen=True)
class PolymarketConfig:
    """Polymarket API endpoints and auth."""
    clob_url: str = "https://clob.polymarket.com"
    gamma_url: str = "https://gamma-api.polymarket.com"
    ws_clob_url: str = "wss://ws-subscriptions-clob.polymarket.com/ws/"
    ws_rtds_url: str = "wss://ws-live-data.polymarket.com"
    chain_id: int = 137  # Polygon mainnet
    private_key: str = ""
    wallet_address: str = ""
    signature_type: int = 0  # 0=EOA, 1=POLY_PROXY, 2=GNOSIS_SAFE


@dataclass(frozen=True)
class RiskConfig:
    """Risk management parameters - tight for scalping."""
    max_position_size_usd: float = 100.0
    max_total_exposure_usd: float = 500.0
    max_positions: int = 5
    max_daily_trades: int = 0  # 0 = unlimited
    stop_loss_pct: float = 0.05          # 5% stop loss
    take_profit_pct: float = 0.10        # 10% take profit
    trailing_stop_pct: float = 0.03      # 3% trailing stop
    max_daily_loss_usd: float = 50.0
    # Optional dry-run bypasses for faster testing cycles
    dry_run_ignore_daily_loss_limit: bool = False
    dry_run_ignore_daily_trade_limit: bool = False
    min_liquidity_usd: float = 1000.0
    max_slippage_pct: float = 0.02
    exit_on_any_reversal: bool = True
    time_stop_seconds_before_resolution: int = 60


@dataclass(frozen=True)
class ScalpConfig:
    """BTC scalping strategy parameters."""
    btc_momentum_threshold_pct: float = 0.05   # 0.05% BTC move to trigger
    btc_momentum_window_seconds: int = 10
    min_edge_pct: float = 0.03                 # 3% min edge vs current odds
    max_hold_seconds: int = 300                # Max 5 min hold
    ema_fast_seconds: int = 5
    ema_slow_seconds: int = 15
    signal_confidence_threshold: float = 0.8
    use_market_orders: bool = True
    pre_compute_exit_orders: bool = True
    tick_buffer_size: int = 600                # 10 min of ticks at 1/sec
    max_entry_spread_pct: float = 0.02         # Hard block entries above 2% spread
    edge_spread_buffer_mult: float = 1.0       # Required edge add-on = spread_pct * multiplier
    edge_spread_buffer_min_pct: float = 0.005  # Minimum add-on edge (0.5%)
    lockout_after_stop_loss: bool = True       # One trade per market window after stop loss
    use_price_to_beat_model: bool = True       # Use current-vs-reference odds model
    min_win_probability: float = 0.80          # Minimum model win probability to enter
    odds_volatility_pct_5m: float = 0.0012     # Typical BTC move over 5m for odds calibration
    min_size_fraction_at_threshold: float = 0.35  # Position size at min_win_probability
    high_win_prob_threshold: float = 0.90      # High-confidence regime starts here
    high_win_prob_min_edge_pct: float = 0.008  # Edge floor in high-confidence regime
    enter_every_event: bool = False            # Test mode: ensure one entry per 5m event
    allow_reentry_same_event: bool = True      # Permit re-entry in same 5m event when odds improve
    max_entries_per_event: int = 3             # Hard cap for entries in a single 5m event
    reentry_cooldown_seconds: int = 6          # Wait after exit before re-entering same event
    reentry_min_win_probability: float = 0.86  # Higher bar for re-entries
    forced_entry_deadline_seconds: int = 120   # Enter by this remaining-time deadline
    forced_entry_min_probability: float = 0.55 # Floor probability for forced entry
    forced_entry_min_size_fraction: float = 0.20  # Minimum size fraction for forced entry
    exit_min_win_probability: float = 0.42     # Exit early when held-side odds fall below
    recent_market_memory: int = 120            # Recent resolved events used for calibration
    calibration_strength: float = 0.40         # 0-1 strength for recent-history adjustment
    history_knn_neighbors: int = 24            # Similar recent windows to compare against
    history_min_effective_samples: float = 5.0 # Minimum weighted samples before strong trust
    history_half_life_minutes: float = 180.0   # Recency decay half-life for historical windows
    history_blend_max: float = 0.55            # Max blend weight from historical similarity
    ensemble_momentum_conflict_filter_enabled: bool = True  # Block entries when model side conflicts with BTC momentum direction.
    ensemble_timing_wait_filter_enabled: bool = True        # Enable wait-vs-enter timing blockers.
    ensemble_entry_ready_remaining_override_seconds: int = 0  # >0 overrides dynamic ready_when_remaining gate.
    timing_max_wait_seconds: int = 20          # Entry timing search horizon
    timing_step_seconds: int = 5               # Step size for entry timing permutations
    timing_min_improvement_pct: float = 0.08   # Wait only if projected score improves by this much
    kelly_size_weight: float = 0.45            # Blend weight between prob-size and Kelly-size
    kelly_size_scale: float = 1.25             # Kelly aggressiveness multiplier
    high_edge_threshold_pct: float = 0.06      # Edge level for high-conviction size boost
    high_edge_size_boost: float = 0.15         # Additional size fraction on high-conviction edges
    exit_negative_edge_pct: float = 0.03       # Exit if held-side edge becomes this negative
    exit_prob_floor_near_expiry: float = 0.58  # Higher minimum hold probability near expiry
    entry_window_enabled: bool = True          # If true, only allow entries inside configured remaining-time window
    entry_window_max_remaining_seconds: int = 300  # Earliest remaining-time allowed for new entries
    entry_window_min_remaining_seconds: int = 60   # Latest remaining-time allowed for new entries
    max_trade_size_usd: float = 0.0            # Hard cap per-trade size in USD (<=0 disables cap)
    # Optional web-page reference overlay for Price-to-Beat alignment.
    web_reference_enabled: bool = True
    web_reference_verify_only: bool = False    # If true, compare/log only and never overwrite.
    web_reference_timeout_seconds: float = 8.0
    web_reference_retry_interval_seconds: int = 15
    web_reference_max_elapsed_seconds: int = 220
    web_reference_min_correction_delta_usd: float = 0.50
    web_reference_max_live_gap_usd: float = 350.0
    web_reference_source_of_truth_only: bool = False  # If true, do not trade until web-scraped price-to-beat is set.
    web_reference_browser_fallback_enabled: bool = True  # Use local headless browser when direct HTTP scrape fails.
    web_reference_browser_timeout_seconds: float = 20.0
    web_reference_browser_path: str = ""                 # Optional explicit browser executable path.
    flip_signal: bool = False                  # Flip trading signals (buy becomes sell, sell becomes buy)
    use_ensemble_model: bool = True            # Use ensemble of multiple signals instead of single model
    ai_optimized_trading: bool = True          # Enable AI-driven trading optimization and timing


@dataclass(frozen=True)
class StrategyConfig:
    """General strategy parameters."""
    scan_interval_seconds: int = 10
    min_volume_24h: float = 5000.0
    min_probability_edge: float = 0.03
    momentum_lookback_seconds: int = 30
    price_feed_sources: tuple = ("binance", "coinbase", "bybit", "chainlink")


@dataclass(frozen=True)
class DashboardConfig:
    """Dashboard settings."""
    host: str = "0.0.0.0"
    port: int = 8080
    ws_update_interval_ms: int = 200  # Push updates every 200ms


@dataclass(frozen=True)
class AlertConfig:
    """Alerting configuration."""
    telegram_bot_token: str = ""
    telegram_chat_id: str = ""
    discord_webhook_url: str = ""
    enabled: bool = False


@dataclass(frozen=True)
class NewsConfig:
    """News and sentiment feed configuration."""
    # free-crypto-news SSE stream
    news_sse_url: str = "https://free-crypto-news.com/api/stream"
    news_sentiment_url: str = "https://free-crypto-news.com/api/ai/sentiment"
    news_fear_greed_url: str = "https://free-crypto-news.com/api/market/fear-greed"
    news_poll_interval: int = 60  # Sentiment poll interval (seconds)
    fear_greed_poll_interval: int = 300  # Fear & Greed poll interval (seconds)
    # LunarCrush
    lunarcrush_api_key: str = ""
    lunarcrush_base_url: str = "https://lunarcrush.com/api4/public"
    lunarcrush_poll_interval: int = 60  # Poll interval (seconds)
    # Sentiment signal weights in strategy
    news_signal_weight: float = 0.10
    social_signal_weight: float = 0.05
    # High volatility thresholds
    fear_greed_extreme_low: int = 20   # Extreme Fear
    fear_greed_extreme_high: int = 80  # Extreme Greed
    enabled: bool = True


@dataclass(frozen=True)
class ManualMarketConfig:
    """Manual market configuration (bypasses Gamma API).

    Enable this to bypass Gamma API market discovery and use a manually
    configured market. Useful for testing, development, or when Gamma API
    is unavailable.
    """
    enabled: bool = False

    # Market tokens (from Polymarket)
    up_token_id: str = ""
    down_token_id: str = ""

    # Market metadata
    market_id: str = ""
    market_slug: str = ""
    question: str = "BTC Manual Market"

    # Time window (Unix timestamps)
    start_timestamp: int = 0
    end_timestamp: int = 0

    # Reference price (optional - for comparison)
    reference_price: float = 0.0

    def __post_init__(self):
        """Validate manual config if enabled."""
        if self.enabled:
            if not self.up_token_id or not self.down_token_id:
                raise ValueError("Manual market requires up_token_id and down_token_id")
            if not self.market_id:
                raise ValueError("Manual market requires market_id")
            if self.end_timestamp > 0 and self.end_timestamp <= self.start_timestamp:
                raise ValueError("end_timestamp must be after start_timestamp")


@dataclass
class Settings:
    """Master settings container."""
    polymarket: PolymarketConfig = field(default_factory=PolymarketConfig)
    risk: RiskConfig = field(default_factory=RiskConfig)
    scalp: ScalpConfig = field(default_factory=ScalpConfig)
    strategy: StrategyConfig = field(default_factory=StrategyConfig)
    dashboard: DashboardConfig = field(default_factory=DashboardConfig)
    alerts: AlertConfig = field(default_factory=AlertConfig)
    news: NewsConfig = field(default_factory=NewsConfig)
    manual_market: ManualMarketConfig = field(default_factory=ManualMarketConfig)
    dry_run: bool = True
    log_level: str = "INFO"
    db_path: str = "data/bot.db"


def get_settings() -> Settings:
    """Build Settings from environment variables."""
    pm = PolymarketConfig(
        private_key=os.getenv("PRIVATE_KEY", ""),
        wallet_address=os.getenv("WALLET_ADDRESS", ""),
        signature_type=int(os.getenv("SIGNATURE_TYPE", "0")),
    )
    risk = RiskConfig(
        max_position_size_usd=float(os.getenv("MAX_POSITION_SIZE", "100")),
        max_total_exposure_usd=float(os.getenv("MAX_TOTAL_EXPOSURE", "500")),
        max_daily_trades=int(os.getenv("DAILY_TRADE_LIMIT", "0")),
        max_daily_loss_usd=float(os.getenv("DAILY_LOSS_LIMIT", "50")),
        dry_run_ignore_daily_loss_limit=os.getenv("DRY_RUN_IGNORE_DAILY_LOSS_LIMIT", "false").lower() == "true",
        dry_run_ignore_daily_trade_limit=os.getenv("DRY_RUN_IGNORE_DAILY_TRADE_LIMIT", "false").lower() == "true",
    )
    scalp = ScalpConfig(
        min_edge_pct=float(os.getenv("MIN_EDGE_PCT", "0.03")),
        max_entry_spread_pct=float(os.getenv("MAX_ENTRY_SPREAD_PCT", "0.02")),
        edge_spread_buffer_mult=float(os.getenv("EDGE_SPREAD_BUFFER_MULT", "1.0")),
        edge_spread_buffer_min_pct=float(os.getenv("EDGE_SPREAD_BUFFER_MIN_PCT", "0.005")),
        lockout_after_stop_loss=os.getenv("LOCKOUT_AFTER_STOP_LOSS", "true").lower() == "true",
        use_price_to_beat_model=os.getenv("USE_PRICE_TO_BEAT_MODEL", "true").lower() == "true",
        min_win_probability=float(os.getenv("MIN_WIN_PROBABILITY", "0.80")),
        odds_volatility_pct_5m=float(os.getenv("ODDS_VOLATILITY_PCT_5M", "0.0012")),
        min_size_fraction_at_threshold=float(os.getenv("MIN_SIZE_FRACTION_AT_THRESHOLD", "0.35")),
        high_win_prob_threshold=float(os.getenv("HIGH_WIN_PROB_THRESHOLD", "0.90")),
        high_win_prob_min_edge_pct=float(os.getenv("HIGH_WIN_PROB_MIN_EDGE_PCT", "0.008")),
        enter_every_event=os.getenv("ENTER_EVERY_EVENT", "false").lower() == "true",
        allow_reentry_same_event=os.getenv("ALLOW_REENTRY_SAME_EVENT", "true").lower() == "true",
        max_entries_per_event=int(os.getenv("MAX_ENTRIES_PER_EVENT", "3")),
        reentry_cooldown_seconds=int(os.getenv("REENTRY_COOLDOWN_SECONDS", "6")),
        reentry_min_win_probability=float(os.getenv("REENTRY_MIN_WIN_PROBABILITY", "0.86")),
        forced_entry_deadline_seconds=int(os.getenv("FORCED_ENTRY_DEADLINE_SECONDS", "120")),
        forced_entry_min_probability=float(os.getenv("FORCED_ENTRY_MIN_PROBABILITY", "0.55")),
        forced_entry_min_size_fraction=float(os.getenv("FORCED_ENTRY_MIN_SIZE_FRACTION", "0.20")),
        exit_min_win_probability=float(os.getenv("EXIT_MIN_WIN_PROBABILITY", "0.42")),
        recent_market_memory=int(os.getenv("RECENT_MARKET_MEMORY", "120")),
        calibration_strength=float(os.getenv("CALIBRATION_STRENGTH", "0.40")),
        history_knn_neighbors=int(os.getenv("HISTORY_KNN_NEIGHBORS", "24")),
        history_min_effective_samples=float(os.getenv("HISTORY_MIN_EFFECTIVE_SAMPLES", "5.0")),
        history_half_life_minutes=float(os.getenv("HISTORY_HALF_LIFE_MINUTES", "180.0")),
        history_blend_max=float(os.getenv("HISTORY_BLEND_MAX", "0.55")),
        ensemble_momentum_conflict_filter_enabled=os.getenv(
            "ENSEMBLE_MOMENTUM_CONFLICT_FILTER_ENABLED",
            "true",
        ).lower() == "true",
        ensemble_timing_wait_filter_enabled=os.getenv(
            "ENSEMBLE_TIMING_WAIT_FILTER_ENABLED",
            "true",
        ).lower() == "true",
        ensemble_entry_ready_remaining_override_seconds=int(
            os.getenv("ENSEMBLE_ENTRY_READY_REMAINING_OVERRIDE_SECONDS", "0")
        ),
        timing_max_wait_seconds=int(os.getenv("TIMING_MAX_WAIT_SECONDS", "20")),
        timing_step_seconds=int(os.getenv("TIMING_STEP_SECONDS", "5")),
        timing_min_improvement_pct=float(os.getenv("TIMING_MIN_IMPROVEMENT_PCT", "0.08")),
        kelly_size_weight=float(os.getenv("KELLY_SIZE_WEIGHT", "0.45")),
        kelly_size_scale=float(os.getenv("KELLY_SIZE_SCALE", "1.25")),
        high_edge_threshold_pct=float(os.getenv("HIGH_EDGE_THRESHOLD_PCT", "0.06")),
        high_edge_size_boost=float(os.getenv("HIGH_EDGE_SIZE_BOOST", "0.15")),
        exit_negative_edge_pct=float(os.getenv("EXIT_NEGATIVE_EDGE_PCT", "0.03")),
        exit_prob_floor_near_expiry=float(os.getenv("EXIT_PROB_FLOOR_NEAR_EXPIRY", "0.58")),
        entry_window_enabled=os.getenv("ENTRY_WINDOW_ENABLED", "true").lower() == "true",
        entry_window_max_remaining_seconds=int(os.getenv("ENTRY_WINDOW_MAX_REMAINING_SECONDS", "300")),
        entry_window_min_remaining_seconds=int(os.getenv("ENTRY_WINDOW_MIN_REMAINING_SECONDS", "60")),
        max_trade_size_usd=float(os.getenv("MAX_TRADE_SIZE_USD", "0.0")),
        web_reference_enabled=_env_bool("WEB_REFERENCE_ENABLED", True),
        web_reference_verify_only=_env_bool("WEB_REFERENCE_VERIFY_ONLY", False),
        web_reference_timeout_seconds=float(os.getenv("WEB_REFERENCE_TIMEOUT_SECONDS", "8.0")),
        web_reference_retry_interval_seconds=int(os.getenv("WEB_REFERENCE_RETRY_INTERVAL_SECONDS", "15")),
        web_reference_max_elapsed_seconds=int(os.getenv("WEB_REFERENCE_MAX_ELAPSED_SECONDS", "220")),
        web_reference_min_correction_delta_usd=float(
            os.getenv("WEB_REFERENCE_MIN_CORRECTION_DELTA_USD", "0.5")
        ),
        web_reference_max_live_gap_usd=float(os.getenv("WEB_REFERENCE_MAX_LIVE_GAP_USD", "350.0")),
        web_reference_source_of_truth_only=_env_bool(
            "WEB_REFERENCE_SOURCE_OF_TRUTH_ONLY",
            False,
        ),
        web_reference_browser_fallback_enabled=_env_bool(
            "WEB_REFERENCE_BROWSER_FALLBACK_ENABLED",
            True,
        ),
        web_reference_browser_timeout_seconds=float(
            os.getenv("WEB_REFERENCE_BROWSER_TIMEOUT_SECONDS", "45.0")
        ),
        web_reference_browser_path=os.getenv("WEB_REFERENCE_BROWSER_PATH", "").strip(),
        flip_signal=os.getenv("FLIP_SIGNAL", "false").lower() == "true",
        use_ensemble_model=os.getenv("USE_ENSEMBLE_MODEL", "true").lower() == "true",
        ai_optimized_trading=os.getenv("AI_OPTIMIZED_TRADING", "true").lower() == "true",
    )
    strategy = StrategyConfig(
        scan_interval_seconds=int(os.getenv("SCAN_INTERVAL", "10")),
    )
    alerts = AlertConfig(
        telegram_bot_token=os.getenv("TELEGRAM_BOT_TOKEN", ""),
        telegram_chat_id=os.getenv("TELEGRAM_CHAT_ID", ""),
        discord_webhook_url=os.getenv("DISCORD_WEBHOOK_URL", ""),
        enabled=bool(os.getenv("TELEGRAM_BOT_TOKEN", "") or os.getenv("DISCORD_WEBHOOK_URL", "")),
    )
    dashboard = DashboardConfig(
        port=int(os.getenv("DASHBOARD_PORT", "8080")),
    )
    news = NewsConfig(
        lunarcrush_api_key=os.getenv("LUNARCRUSH_API_KEY", ""),
        enabled=os.getenv("NEWS_ENABLED", "true").lower() == "true",
    )

    # Manual market configuration
    manual_enabled = os.getenv("MANUAL_MARKET_ENABLED", "false").lower() == "true"
    manual_market = ManualMarketConfig(
        enabled=manual_enabled,
        up_token_id=os.getenv("MANUAL_UP_TOKEN_ID", ""),
        down_token_id=os.getenv("MANUAL_DOWN_TOKEN_ID", ""),
        market_id=os.getenv("MANUAL_MARKET_ID", ""),
        market_slug=os.getenv("MANUAL_MARKET_SLUG", ""),
        question=os.getenv("MANUAL_MARKET_QUESTION", "BTC Manual Market"),
        start_timestamp=int(os.getenv("MANUAL_START_TIMESTAMP", "0")),
        end_timestamp=int(os.getenv("MANUAL_END_TIMESTAMP", "0")),
        reference_price=float(os.getenv("MANUAL_REFERENCE_PRICE", "0.0")),
    )

    return Settings(
        polymarket=pm,
        risk=risk,
        scalp=scalp,
        strategy=strategy,
        alerts=alerts,
        dashboard=dashboard,
        news=news,
        manual_market=manual_market,
        dry_run=os.getenv("DRY_RUN", "true").lower() == "true",
        log_level=os.getenv("LOG_LEVEL", "INFO"),
    )
