"""
BTC Direction Scalping Strategy - PRIMARY strategy.
Detects BTC momentum via exchange feeds, trades Polymarket Up/Down markets.
Exits immediately on reversal - no hesitation.
"""

import time
import math
from collections import deque
from dataclasses import dataclass
from typing import Optional, Any
from enum import Enum
from heapq import nlargest

from feeds.price_aggregator import AggregatedState
from strategy.market_scanner import TrackedMarket
from config.settings import ScalpConfig, RiskConfig
from utils.logger import get_logger
from strategy.microstructure import MicrostructureFeatures
from feeds.news_integration import ExternalDataIntegrator

log = get_logger("btc_scalp")


class SignalType(Enum):
    NONE = "none"
    BUY_UP = "buy_up"       # Buy Yes on Up market
    BUY_DOWN = "buy_down"   # Buy Yes on Down market (or No on Up)
    EXIT = "exit"           # Exit current position


@dataclass
class ScalpSignal:
    """Trading signal from the BTC scalp strategy."""
    signal_type: SignalType
    token_id: str = ""
    market_id: str = ""
    price: float = 0.0
    size: float = 0.0
    confidence: float = 0.0
    reason: str = ""
    btc_price: float = 0.0
    btc_momentum: float = 0.0
    edge_pct: float = 0.0
    required_edge_pct: float = 0.0
    win_probability: float = 0.0
    model_up_probability: float = 0.0
    model_down_probability: float = 0.0
    market_probability: float = 0.0
    price_to_beat: float = 0.0
    distance_to_beat: float = 0.0
    seconds_remaining: float = 0.0
    force_entry: bool = False
    is_reentry: bool = False
    timestamp: float = 0.0


class BtcScalpStrategy:
    """BTC direction scalping on Polymarket.

    Entry logic:
    1. Detect BTC momentum (price moving >threshold in <window)
    2. Check if Polymarket odds haven't fully adjusted (edge exists)
    3. Enter in direction of momentum

    Exit logic (ANY triggers immediate exit):
    1. BTC momentum reverses
    2. Position P&L drops below stop-loss
    3. Position P&L reaches take-profit
    4. Max hold time exceeded
    5. Approaching market resolution
    """
    _EVENT_WINDOW_SECONDS = 300.0
    _EPS = 1e-9
    _MIN_EXECUTABLE_TRADE_USD = 5.0

    def __init__(self, scalp_config: ScalpConfig, risk_config: RiskConfig, news_config=None):
        self._config = scalp_config
        self._risk = risk_config
        self._last_signal_time: float = 0.0
        self._cooldown_seconds: float = 5.0  # Min time between signals
        self._in_position: bool = False
        self._position_direction: int = 0  # +1 up, -1 down
        self._peak_pnl: float = 0.0  # Track peak P&L for trailing stop
        self._stop_loss_locked_markets: set[str] = set()
        self._lockout_log_time: dict[str, float] = {}
        self._lockout_log_cooldown_seconds: float = 10.0
        self._entry_gate_log_interval_seconds: float = 3.0
        self._last_entry_gate_log_time: float = 0.0
        self._last_entry_gate_key: tuple[str, str] = ("", "")
        self._event_entry_counts: dict[str, int] = {}
        self._market_last_exit_ts: dict[str, float] = {}
        self._market_snapshots: dict[str, dict[str, Any]] = {}
        self._calibration_stats: dict[tuple[str, str], dict[str, int]] = {}
        self._calibration_events: deque = deque()
        self._resolved_feature_events: deque = deque()

        # Enhanced historical tracking for pattern recognition
        self._trade_history: deque = deque(maxlen=1000)  # Store recent trades
        self._performance_by_condition: dict = {}  # Track performance by market conditions
        self._pattern_cache: dict = {}  # Cache for recognized patterns
        self._consecutive_wins: int = 0
        self._consecutive_losses: int = 0
        self._total_trades: int = 0
        self._winning_trades: int = 0

        # Market microstructure analysis
        self._microstructure_features = MicrostructureFeatures()
        self._liquidity_levels = {}

        # External data integration (news, sentiment, etc.)
        if news_config:
            self._external_data_integrator = ExternalDataIntegrator(news_config)
        else:
            # Fallback to default settings
            from config.settings import get_settings
            settings = get_settings()
            self._external_data_integrator = ExternalDataIntegrator(settings.news)

    def evaluate(
        self,
        state: AggregatedState,
        market: Optional[TrackedMarket],
        has_position: bool = False,
        position_pnl_pct: float = 0.0,
        position_age_seconds: float = 0.0,
        position_side: str = "",
    ) -> ScalpSignal:
        """Evaluate current state and generate signal.

        Called on every price tick for maximum speed.
        Must be fast - no I/O, no blocking.
        """
        now = time.time()

        # If in position, check exit conditions FIRST (speed priority)
        if has_position:
            return self._check_exit(
                state, market, position_pnl_pct, position_age_seconds, now, position_side
            )

        # Analyze historical patterns to inform current decisions
        historical_analysis = self._analyze_historical_patterns(state, market)
        
        # Check entry conditions
        signal = self._check_entry(state, market, now)
        
        # Apply historical analysis adjustments to the signal
        if signal.signal_type != SignalType.NONE and historical_analysis['confidence_multiplier'] != 1.0:
            # Adjust position size based on historical performance
            adjustment = historical_analysis['confidence_multiplier']
            signal.size = signal.size * adjustment
            signal.reason = f"{signal.reason}_historical_adj_{historical_analysis['adjustment_reason']}"
        
        # Apply microstructure analysis if available
        if signal.signal_type != SignalType.NONE and market is not None:
            microstructure_signals = self._get_microstructure_signals(market)
            if microstructure_signals:
                signal = self._apply_microstructure_adjustments(signal, microstructure_signals)

        if signal.signal_type != SignalType.NONE and signal.size > 0:
            signal.size = self._apply_trade_size_limits(signal.size)
        
        return signal

    def _check_exit(
        self,
        state: AggregatedState,
        market: Optional[TrackedMarket],
        pnl_pct: float,
        age_seconds: float,
        now: float,
        position_side: str = "",
    ) -> ScalpSignal:
        """Check if we should exit. ANY condition triggers immediate exit."""

        held_direction = self._position_direction
        held_side = position_side.upper().strip() if position_side else ""
        if held_side == "UP":
            held_direction = 1
        elif held_side == "DOWN":
            held_direction = -1

        # 1. Stop loss - TIGHT for scalping
        if pnl_pct <= -self._risk.stop_loss_pct:
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason=f"stop_loss_hit_{pnl_pct:.2%}",
                confidence=1.0,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 2. Take profit
        if pnl_pct >= self._risk.take_profit_pct:
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason=f"take_profit_{pnl_pct:.2%}",
                confidence=1.0,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 3. Max hold time
        if age_seconds >= self._config.max_hold_seconds:
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason=f"time_stop_{age_seconds:.0f}s",
                confidence=1.0,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 4. Odds deterioration exit: cut quickly when win odds fall too low.
        #    Grace period: skip this check in the first 3 seconds after entry.
        #    This prevents the edge_adverse exit from firing on the very first tick
        #    before the position has time to develop.
        _EDGE_EXIT_GRACE_SECONDS = 3.0
        if (
            market is not None
            and market.reference_btc_price > 0
            and state.median_price > 0
            and held_direction != 0
            and age_seconds >= _EDGE_EXIT_GRACE_SECONDS
        ):
            up_prob_base, _, distance_to_beat, _ = self._estimate_resolution_odds(state, market)
            distance_pct = abs(distance_to_beat) / max(state.median_price, self._EPS)
            calib_key = self._calibration_key(market.seconds_remaining, distance_pct)
            up_prob_model = self._apply_recent_calibration(up_prob_base, calib_key)
            hist_up_prob, hist_weight, hist_n = self._historical_similarity_up_probability(
                seconds_remaining=market.seconds_remaining,
                distance_pct_abs=distance_pct,
                velocity_norm=self._velocity_norm(state),
                momentum_norm=self._momentum_norm(state),
                market_up_prob=market.up_price,
            )
            up_prob = self._blend_probability(up_prob_model, hist_up_prob, hist_weight)
            down_prob = 1.0 - up_prob
            held_prob = up_prob if held_direction == 1 else down_prob
            held_market_prob = market.up_price if held_direction == 1 else market.down_price
            held_edge = held_prob - held_market_prob
            dynamic_exit_floor = self._dynamic_exit_probability_floor(market.seconds_remaining)
            should_exit = (
                held_prob < dynamic_exit_floor
                or held_edge <= -self._config.exit_negative_edge_pct
            )
            if should_exit:
                reason = (
                    f"odds_dropped_{held_prob:.2%}"
                    if held_prob < dynamic_exit_floor
                    else f"edge_adverse_{held_edge:.2%}"
                )
                return ScalpSignal(
                    signal_type=SignalType.EXIT,
                    reason=reason,
                    confidence=1.0,
                    timestamp=now,
                    btc_price=state.median_price,
                    win_probability=held_prob,
                    model_up_probability=up_prob,
                    model_down_probability=down_prob,
                    market_probability=held_market_prob,
                    edge_pct=held_edge,
                    price_to_beat=market.reference_btc_price,
                    distance_to_beat=distance_to_beat,
                    seconds_remaining=market.seconds_remaining,
                )
            elif hist_weight > 0:
                log.debug(
                    "hold_probability_update",
                    held_prob=f"{held_prob:.2%}",
                    edge=f"{held_edge:.2%}",
                    floor=f"{dynamic_exit_floor:.2%}",
                    hist_weight=f"{hist_weight:.2f}",
                    hist_effective_n=f"{hist_n:.2f}",
                    remaining=f"{market.seconds_remaining:.0f}s",
                )

        # 5. Momentum reversal - THE KEY EXIT
        if held_direction != 0 and state.direction != 0:
            if state.direction != held_direction:
                return ScalpSignal(
                    signal_type=SignalType.EXIT,
                    reason="momentum_reversal",
                    confidence=state.confidence,
                    timestamp=now,
                    btc_price=state.median_price,
                    btc_momentum=state.momentum,
                )

        # 6. Momentum died (went neutral) and we're not profitable
        if state.direction == 0 and pnl_pct < 0.02:
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason="momentum_died_unprofitable",
                confidence=0.7,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 7. Trailing stop (if profitable, tighten stop)
        self._peak_pnl = max(self._peak_pnl, pnl_pct)
        if self._peak_pnl > 0.03 and pnl_pct < self._peak_pnl - self._risk.trailing_stop_pct:
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason=f"trailing_stop_{pnl_pct:.2%}_from_peak_{self._peak_pnl:.2%}",
                confidence=1.0,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 8. Advanced volatility-based exit
        if self._should_exit_on_volatility(state, pnl_pct, age_seconds):
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason="high_volatility_exit",
                confidence=0.8,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 9. Advanced time-based exit (dynamic based on market conditions)
        if self._should_exit_on_time_conditions(age_seconds, market, pnl_pct):
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason="time_condition_exit",
                confidence=0.7,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 10. Profit booking at multiple levels
        if self._should_partial_take_profit(pnl_pct, age_seconds):
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason="partial_take_profit",
                confidence=0.9,
                timestamp=now,
                btc_price=state.median_price,
            )

        # 11. Window expiring - exit before resolution
        if market is not None and market.seconds_remaining <= 60:
            return ScalpSignal(
                signal_type=SignalType.EXIT,
                reason="window_expiring",
                confidence=1.0,
                timestamp=now,
                btc_price=state.median_price,
            )

        return ScalpSignal(signal_type=SignalType.NONE, timestamp=now)

    def _get_microstructure_signals(self, market: TrackedMarket) -> dict:
        """Get microstructure-based trading signals."""
        try:
            signals = self._microstructure_features.get_microstructure_signals()
            return signals
        except Exception:
            # If microstructure analysis fails, return empty dict
            return {}

    def _apply_microstructure_adjustments(self, signal: ScalpSignal, microstructure_signals: dict) -> ScalpSignal:
        """Apply microstructure-based adjustments to the trading signal."""
        # Adjust signal based on liquidity imbalance
        liquidity_imbalance = microstructure_signals.get('liquidity_imbalance', 0.0)
        
        # If there's significant ask liquidity (potential downward pressure), 
        # reduce position size for UP trades or increase for DOWN trades
        if liquidity_imbalance > 0.3:  # Significant ask liquidity
            if signal.signal_type == SignalType.BUY_UP:
                signal.size *= 0.7  # Reduce size for UP trade
                signal.reason += "_liquidity_ask_heavy"
            elif signal.signal_type == SignalType.BUY_DOWN:
                signal.size *= 1.2  # Increase size for DOWN trade (capped below)
                signal.reason += "_liquidity_ask_heavy_supports_down"
        
        # If there's significant bid liquidity (potential upward pressure),
        # reduce position size for DOWN trades or increase for UP trades
        elif liquidity_imbalance < -0.3:  # Significant bid liquidity
            if signal.signal_type == SignalType.BUY_DOWN:
                signal.size *= 0.7  # Reduce size for DOWN trade
                signal.reason += "_liquidity_bid_heavy"
            elif signal.signal_type == SignalType.BUY_UP:
                signal.size *= 1.2  # Increase size for UP trade (capped below)
                signal.reason += "_liquidity_bid_heavy_supports_up"
        
        # Adjust based on spread widening (more uncertainty = smaller positions)
        spread_widening = microstructure_signals.get('spread_widening', 0.0)
        if spread_widening > 0.5:  # Significant spread widening
            signal.size *= 0.6  # Reduce position size due to increased uncertainty
            signal.reason += "_spread_widening_caution"
        
        # Cap the position size to configured/risk limits.
        signal.size = self._apply_trade_size_limits(signal.size)
        
        return signal

    def _should_exit_on_volatility(self, state: AggregatedState, pnl_pct: float, age_seconds: float) -> bool:
        """Determine if we should exit based on market volatility."""
        # Placeholder for volatility calculation
        # This would need access to recent price volatility data
        # For now, using a simple approach based on momentum
        if hasattr(state, 'volatility') and state.volatility is not None:
            # Exit if volatility is too high and we're not significantly profitable
            high_vol_threshold = 0.005  # 0.5% volatility threshold
            if state.volatility > high_vol_threshold and pnl_pct < 0.03:  # Less than 3% profit
                return True
        return False

    def _should_exit_on_time_conditions(self, age_seconds: float, market: Optional[TrackedMarket], pnl_pct: float) -> bool:
        """Determine if we should exit based on advanced time conditions."""
        if market is None:
            return False
            
        # Exit earlier if approaching expiration and not profitable
        seconds_to_expire = market.seconds_remaining
        if seconds_to_expire < 120 and pnl_pct < 0.02:  # Less than 2 mins to expire and less than 2% profit
            return True
            
        # Exit if holding too long in low-movement conditions
        if age_seconds > 120 and abs(pnl_pct) < 0.01:  # More than 2 mins and less than 1% movement
            return True
            
        return False

    def _should_partial_take_profit(self, pnl_pct: float, age_seconds: float) -> bool:
        """Determine if we should partially take profit at certain levels."""
        # Take partial profit at 5% gain
        if pnl_pct >= 0.05:
            return True
        # Take partial profit if position is older and has some profit
        if age_seconds > 60 and pnl_pct >= 0.03:
            return True
        return False

    def _check_entry(
        self,
        state: AggregatedState,
        market: Optional[TrackedMarket],
        now: float,
    ) -> ScalpSignal:
        """Check if we should enter a new position."""

        # Cooldown between signals
        if now - self._last_signal_time < self._cooldown_seconds:
            return self._no_entry(
                now,
                reason="cooldown_active",
                cooldown_left=max(self._cooldown_seconds - (now - self._last_signal_time), 0.0),
            )

        # Need a market to trade
        if market is None or not market.up_token_id:
            return self._no_entry(now, reason="no_tradeable_market")

        entry_count = self._event_entry_counts.get(market.market_id, 0)
        is_reentry = entry_count > 0
        if self._config.enter_every_event and is_reentry:
            if not self._config.allow_reentry_same_event:
                return self._no_entry(
                    now,
                    reason="already_traded_this_event",
                    market_id=market.market_id[:16],
                    entries=entry_count,
                    remaining=f"{market.seconds_remaining:.0f}s",
                )

            max_entries = max(int(self._config.max_entries_per_event), 1)
            if entry_count >= max_entries:
                return self._no_entry(
                    now,
                    reason="max_entries_reached_this_event",
                    market_id=market.market_id[:16],
                    entries=entry_count,
                    max_entries=max_entries,
                    remaining=f"{market.seconds_remaining:.0f}s",
                )

            cooldown = max(float(self._config.reentry_cooldown_seconds), 0.0)
            last_exit = float(self._market_last_exit_ts.get(market.market_id, 0.0))
            if cooldown > 0 and last_exit > 0 and (now - last_exit) < cooldown:
                return self._no_entry(
                    now,
                    reason="reentry_cooldown",
                    market_id=market.market_id[:16],
                    entries=entry_count,
                    cooldown_left=max(cooldown - (now - last_exit), 0.0),
                    remaining=f"{market.seconds_remaining:.0f}s",
                )

        # One trade per window after a stop-loss in this market.
        if (
            self._config.lockout_after_stop_loss
            and market.market_id in self._stop_loss_locked_markets
        ):
            last_log = self._lockout_log_time.get(market.market_id, 0.0)
            if now - last_log >= self._lockout_log_cooldown_seconds:
                self._lockout_log_time[market.market_id] = now
                log.info(
                    "entry_blocked_after_stop_loss",
                    market_id=market.market_id[:16],
                    remaining=f"{market.seconds_remaining:.0f}s",
                )
            return self._no_entry(
                now,
                reason="window_locked_after_stop_loss",
                market_id=market.market_id[:16],
                remaining=f"{market.seconds_remaining:.0f}s",
            )

        # Window-awareness: only enter inside configured remaining-time window.
        if self._config.entry_window_enabled:
            entry_min_remaining, entry_max_remaining = self._entry_window_bounds()
            if market.seconds_remaining > entry_max_remaining:
                return self._no_entry(
                    now,
                    reason="outside_entry_window_too_early",
                    market_id=market.market_id[:16],
                    remaining=f"{market.seconds_remaining:.0f}s",
                    max_remaining=f"{entry_max_remaining:.0f}s",
                    min_remaining=f"{entry_min_remaining:.0f}s",
                )
            if market.seconds_remaining < entry_min_remaining:
                return self._no_entry(
                    now,
                    reason="outside_entry_window_too_late",
                    market_id=market.market_id[:16],
                    remaining=f"{market.seconds_remaining:.0f}s",
                    max_remaining=f"{entry_max_remaining:.0f}s",
                    min_remaining=f"{entry_min_remaining:.0f}s",
                )

        # Need sufficient sources
        if state.sources_active < 2:
            return self._no_entry(
                now,
                reason="insufficient_price_sources",
                sources=state.sources_active,
            )

        # If price-to-beat model is enabled, do not fallback-trade without a valid reference.
        if self._config.use_price_to_beat_model and market.reference_btc_price <= 0:
            return self._no_entry(
                now,
                reason="reference_price_pending",
                market_id=market.market_id[:16],
                remaining=f"{market.seconds_remaining:.0f}s",
                elapsed=f"{market.seconds_elapsed:.0f}s",
            )

        # Primary mode: use current-vs-price-to-beat model when reference is available.
        if (
            self._config.use_price_to_beat_model
            and market.reference_btc_price > 0
            and state.median_price > 0
        ):
            # Generate multiple signals for ensemble approach
            if self._config.use_ensemble_model:
                return self._check_entry_ensemble(state, market, now)
            else:
                return self._check_entry_price_to_beat(state, market, now)

        # Fallback mode: momentum + market-pricing edge only.
        if state.direction == 0 or state.confidence < self._config.signal_confidence_threshold:
            return self._no_entry(
                now,
                reason="weak_direction_or_confidence",
                direction=state.direction,
                confidence=f"{state.confidence:.2f}",
            )

        # Check if edge exists (odds haven't fully adjusted)
        if state.direction == 1:  # BTC going UP
            current_up_price = market.up_price
            # If Up is already priced high, no edge
            fair_value = 0.5 + (state.confidence * 0.3)  # Our estimate
            edge = fair_value - current_up_price
            if edge < self._config.min_edge_pct:
                return self._no_entry(
                    now,
                    reason="edge_below_minimum",
                    edge=f"{edge:.2%}",
                    min_edge=f"{self._config.min_edge_pct:.2%}",
                    market_id=market.market_id[:16],
                )

            # Apply signal flip if configured
            if self._config.flip_signal:
                # Instead of BUY_UP, we BUY_DOWN (opposite signal)
                self._last_signal_time = now
                self._position_direction = -1
                return ScalpSignal(
                    signal_type=SignalType.BUY_DOWN,
                    token_id=market.down_token_id,
                    market_id=market.market_id,
                    price=market.down_price,
                    size=self._apply_trade_size_limits(
                        self._risk.max_position_size_usd * max(0.25, min(state.confidence, 1.0))
                    ),
                    confidence=state.confidence,
                    reason="btc_momentum_up_flipped",
                    btc_price=state.median_price,
                    btc_momentum=state.momentum,
                    edge_pct=edge,
                    required_edge_pct=self._config.min_edge_pct,
                    timestamp=now,
                )
            else:
                self._last_signal_time = now
                self._position_direction = 1
                return ScalpSignal(
                    signal_type=SignalType.BUY_UP,
                    token_id=market.up_token_id,
                    market_id=market.market_id,
                    price=current_up_price,
                    size=self._apply_trade_size_limits(
                        self._risk.max_position_size_usd * max(0.25, min(state.confidence, 1.0))
                    ),
                    confidence=state.confidence,
                    reason="btc_momentum_up",
                    btc_price=state.median_price,
                    btc_momentum=state.momentum,
                    edge_pct=edge,
                    required_edge_pct=self._config.min_edge_pct,
                    timestamp=now,
                )

        elif state.direction == -1:  # BTC going DOWN
            current_down_price = market.down_price
            fair_value = 0.5 + (state.confidence * 0.3)
            edge = fair_value - current_down_price
            if edge < self._config.min_edge_pct:
                return self._no_entry(
                    now,
                    reason="edge_below_minimum",
                    edge=f"{edge:.2%}",
                    min_edge=f"{self._config.min_edge_pct:.2%}",
                    market_id=market.market_id[:16],
                )

            # Apply signal flip if configured
            if self._config.flip_signal:
                # Instead of BUY_DOWN, we BUY_UP (opposite signal)
                self._last_signal_time = now
                self._position_direction = 1
                return ScalpSignal(
                    signal_type=SignalType.BUY_UP,
                    token_id=market.up_token_id,
                    market_id=market.market_id,
                    price=market.up_price,
                    size=self._apply_trade_size_limits(
                        self._risk.max_position_size_usd * max(0.25, min(state.confidence, 1.0))
                    ),
                    confidence=state.confidence,
                    reason="btc_momentum_down_flipped",
                    btc_price=state.median_price,
                    btc_momentum=state.momentum,
                    edge_pct=edge,
                    required_edge_pct=self._config.min_edge_pct,
                    timestamp=now,
                )
            else:
                self._last_signal_time = now
                self._position_direction = -1
                return ScalpSignal(
                    signal_type=SignalType.BUY_DOWN,
                    token_id=market.down_token_id,
                    market_id=market.market_id,
                    price=current_down_price,
                    size=self._apply_trade_size_limits(
                        self._risk.max_position_size_usd * max(0.25, min(state.confidence, 1.0))
                    ),
                    confidence=state.confidence,
                    reason="btc_momentum_down",
                    btc_price=state.median_price,
                    btc_momentum=state.momentum,
                    edge_pct=edge,
                    required_edge_pct=self._config.min_edge_pct,
                    timestamp=now,
                )

        return self._no_entry(now, reason="unsupported_direction", direction=state.direction)

    def _entry_window_bounds(self) -> tuple[float, float]:
        """Return normalized (min_remaining, max_remaining) entry window bounds."""
        min_remaining = max(float(self._config.entry_window_min_remaining_seconds), 0.0)
        max_remaining = max(float(self._config.entry_window_max_remaining_seconds), 0.0)
        if max_remaining < min_remaining:
            min_remaining, max_remaining = max_remaining, min_remaining
        max_remaining = min(max_remaining, self._EVENT_WINDOW_SECONDS)
        return min_remaining, max_remaining

    def _apply_trade_size_limits(self, size_usd: float) -> float:
        """Apply risk/max-trade caps and keep minimum executable size when feasible."""
        size = max(float(size_usd), 0.0)
        cap = max(float(self._risk.max_position_size_usd), 0.0)
        if self._config.max_trade_size_usd > 0:
            cap = min(cap, float(self._config.max_trade_size_usd))
        size = min(size, cap)
        if 0 < size < self._MIN_EXECUTABLE_TRADE_USD and cap >= self._MIN_EXECUTABLE_TRADE_USD:
            size = self._MIN_EXECUTABLE_TRADE_USD
        return round(size, 2)

    def _check_entry_ensemble(
        self,
        state: AggregatedState,
        market: TrackedMarket,
        now: float,
    ) -> ScalpSignal:
        """Check entry using ensemble of multiple signals."""
        
        # Get the primary model signal
        primary_up_prob, primary_down_prob, distance_to_beat, model_sigma = self._estimate_resolution_odds(state, market)
        
        # Get technical indicator signal
        tech_up_prob, tech_down_prob = self._technical_indicator_signal(state, market)
        
        # Get volume-based signal
        vol_up_prob, vol_down_prob = self._volume_based_signal(state, market)
        
        # Get sentiment-based signal
        sent_up_prob, sent_down_prob = self._sentiment_based_signal(state, market)
        
        # Get news sentiment signal if available
        news_up_prob, news_down_prob = self._news_sentiment_signal(state, market)
        
        # Combine all signals
        combined_up_prob, combined_down_prob = self._combine_signals(
            primary_up_prob, primary_down_prob,
            tech_up_prob, tech_down_prob,
            vol_up_prob, vol_down_prob,
            sent_up_prob, sent_down_prob,
            news_up_prob, news_down_prob
        )
        
        # Determine winning side based on combined probabilities
        win_side = "UP" if combined_up_prob >= combined_down_prob else "DOWN"
        win_prob = combined_up_prob if win_side == "UP" else combined_down_prob
        market_prob = market.up_price if win_side == "UP" else market.down_price
        required_edge = self._required_model_edge(win_prob)
        edge = win_prob - market_prob
        
        # Store snapshot for calibration
        distance_pct = abs(distance_to_beat) / state.median_price if state.median_price > 0 else 0.0
        calib_key = self._calibration_key(market.seconds_remaining, distance_pct)
        velocity_norm = self._velocity_norm(state)
        momentum_norm = self._momentum_norm(state)
        
        entry_count = self._event_entry_counts.get(market.market_id, 0)
        is_reentry = entry_count > 0
        self._market_snapshots[market.market_id] = {
            "side": win_side,
            "key": calib_key,
            "up_prob_base": primary_up_prob,
            "up_prob_model": combined_up_prob,  # Using ensemble model probability
            "up_prob_final": combined_up_prob,
            "down_prob_final": combined_down_prob,
            "win_prob": win_prob,
            "market_up_prob": market.up_price,
            "market_down_prob": market.down_price,
            "distance_pct_abs": distance_pct,
            "velocity_norm": velocity_norm,
            "momentum_norm": momentum_norm,
            "seconds_remaining": market.seconds_remaining,
            "historical_up_prob": 0.5,  # Placeholder for historical similarity
            "historical_weight": 0.0,   # Placeholder for historical similarity
            "historical_effective_n": 0.0,  # Placeholder for historical similarity
            "updated_at": now,
        }

        force_mode = (
            self._config.enter_every_event
            and not is_reentry
            and market.seconds_remaining <= self._config.forced_entry_deadline_seconds
        )

        model_direction = 1 if win_side == "UP" else -1
        if (
            self._config.ensemble_momentum_conflict_filter_enabled
            and
            state.direction != 0
            and state.direction != model_direction
            and win_prob < self._config.high_win_prob_threshold
            and not force_mode
        ):
            return self._no_entry(
                now,
                reason="ensemble_model_momentum_conflict",
                direction=state.direction,
                model_side=win_side,
                win_prob=f"{win_prob:.2%}",
                remaining=f"{market.seconds_remaining:.0f}s",
            )

        # Timing gate: wait for stronger confirmation unless this is forced-entry mode.
        timing = self._entry_timing_decision(
            win_prob=win_prob,
            market_prob=market_prob,
            edge=edge,
            seconds_remaining=market.seconds_remaining,
        )
        entry_ready_remaining = self._effective_entry_ready_remaining(win_prob)
        if self._config.ensemble_timing_wait_filter_enabled and not force_mode and timing["should_wait"]:
            return self._no_entry(
                now,
                reason="ensemble_timing_wait",
                win_prob=f"{win_prob:.2%}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                now_score=f"{timing['now_score']:.4f}",
                best_score=f"{timing['best_score']:.4f}",
                wait_seconds=f"{timing['wait_seconds']:.0f}s",
                remaining=f"{market.seconds_remaining:.0f}s",
                model_side=win_side,
            )
        if (
            self._config.ensemble_timing_wait_filter_enabled
            and not force_mode
            and market.seconds_remaining > entry_ready_remaining
        ):
            return self._no_entry(
                now,
                reason="ensemble_timing_wait_for_better_entry",
                win_prob=f"{win_prob:.2%}",
                ready_when_remaining=f"{entry_ready_remaining:.0f}s",
                remaining=f"{market.seconds_remaining:.0f}s",
                model_side=win_side,
            )

        min_prob_required = (
            self._config.forced_entry_min_probability
            if force_mode
            else (
                max(self._config.min_win_probability, self._config.reentry_min_win_probability)
                if is_reentry
                else self._config.min_win_probability
            )
        )
        if win_prob < min_prob_required:
            return self._no_entry(
                now,
                reason="ensemble_win_probability_too_low",
                win_prob=f"{win_prob:.2%}",
                min_win_prob=f"{min_prob_required:.2%}",
                price_to_beat=f"${market.reference_btc_price:,.2f}",
                btc_price=f"${state.median_price:,.2f}",
                delta=f"${distance_to_beat:+.2f}",
                remaining=f"{market.seconds_remaining:.0f}s",
            )

        # Even in force_mode, require a minimum edge floor to avoid
        # entering when the model has zero or negative edge.
        effective_required_edge = required_edge if not force_mode else max(required_edge * 0.5, 0.02)
        if edge < effective_required_edge:
            return self._no_entry(
                now,
                reason="ensemble_edge_below_model_threshold",
                win_prob=f"{win_prob:.2%}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                required_edge=f"{effective_required_edge:.2%}",
                model_side=win_side,
                remaining=f"{market.seconds_remaining:.0f}s",
                force_mode=force_mode,
            )

        size_factor = self._size_factor_from_probability(win_prob)
        kelly_factor = self._kelly_size_factor(win_prob, market_prob)
        size_factor = self._blend_size_factors(size_factor, kelly_factor)
        if edge >= self._config.high_edge_threshold_pct:
            size_factor = min(1.0, size_factor + self._config.high_edge_size_boost)
        if force_mode:
            size_factor = max(size_factor, self._config.forced_entry_min_size_fraction)
        target_size_usd = self._apply_trade_size_limits(self._risk.max_position_size_usd * size_factor)

        self._last_signal_time = now
        self._position_direction = model_direction

        # Apply signal flip if configured
        if self._config.flip_signal:
            # Flip the win_side: UP becomes DOWN, DOWN becomes UP
            flipped_win_side = "DOWN" if win_side == "UP" else "UP"
            token_id = market.up_token_id if flipped_win_side == "UP" else market.down_token_id
            token_price = market.up_price if flipped_win_side == "UP" else market.down_price
            signal_type = SignalType.BUY_UP if flipped_win_side == "UP" else SignalType.BUY_DOWN
            
            log.info(
                "ensemble_odds_signal",
                market_id=market.market_id[:16],
                side=f"{win_side}_flipped_to_{flipped_win_side}",
                win_prob=f"{win_prob:.2%}",
                model_up=f"{combined_up_prob:.2%}",
                model_down=f"{combined_down_prob:.2%}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                required_edge=f"{required_edge:.2%}",
                force_mode=force_mode,
                reentry=is_reentry,
                entries=entry_count,
                price_to_beat=f"${market.reference_btc_price:,.2f}",
                btc_price=f"${state.median_price:,.2f}",
                delta=f"${distance_to_beat:+.2f}",
                sigma=f"${model_sigma:.2f}",
                remaining=f"{market.seconds_remaining:.0f}s",
                entry_score=f"{timing['now_score']:.4f}",
                kelly_factor=f"{kelly_factor:.2f}",
                size_factor=f"{size_factor:.2f}",
                size_target=target_size_usd,
            )

            return ScalpSignal(
                signal_type=signal_type,
                token_id=token_id,
                market_id=market.market_id,
                price=token_price,
                size=target_size_usd,
                confidence=min(1.0, max(state.confidence, win_prob)),
                reason="ensemble_forced_entry_flipped" if force_mode else ("ensemble_reentry_flipped" if is_reentry else "ensemble_model_flipped"),
                btc_price=state.median_price,
                btc_momentum=state.momentum,
                edge_pct=edge,
                required_edge_pct=0.0 if force_mode else required_edge,
                win_probability=win_prob,
                model_up_probability=combined_up_prob,
                model_down_probability=combined_down_prob,
                market_probability=market_prob,
                price_to_beat=market.reference_btc_price,
                distance_to_beat=distance_to_beat,
                seconds_remaining=market.seconds_remaining,
                force_entry=force_mode,
                is_reentry=is_reentry,
                timestamp=now,
            )
        else:
            token_id = market.up_token_id if win_side == "UP" else market.down_token_id
            token_price = market.up_price if win_side == "UP" else market.down_price
            signal_type = SignalType.BUY_UP if win_side == "UP" else SignalType.BUY_DOWN

            log.info(
                "ensemble_odds_signal",
                market_id=market.market_id[:16],
                side=win_side,
                win_prob=f"{win_prob:.2%}",
                model_up=f"{combined_up_prob:.2%}",
                model_down=f"{combined_down_prob:.2%}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                required_edge=f"{required_edge:.2%}",
                force_mode=force_mode,
                reentry=is_reentry,
                entries=entry_count,
                price_to_beat=f"${market.reference_btc_price:,.2f}",
                btc_price=f"${state.median_price:,.2f}",
                delta=f"${distance_to_beat:+.2f}",
                sigma=f"${model_sigma:.2f}",
                remaining=f"{market.seconds_remaining:.0f}s",
                entry_score=f"{timing['now_score']:.4f}",
                kelly_factor=f"{kelly_factor:.2f}",
                size_factor=f"{size_factor:.2f}",
                size_target=target_size_usd,
            )

            return ScalpSignal(
                signal_type=signal_type,
                token_id=token_id,
                market_id=market.market_id,
                price=token_price,
                size=target_size_usd,
                confidence=min(1.0, max(state.confidence, win_prob)),
                reason="ensemble_forced_entry" if force_mode else ("ensemble_reentry" if is_reentry else "ensemble_model"),
                btc_price=state.median_price,
                btc_momentum=state.momentum,
                edge_pct=edge,
                required_edge_pct=0.0 if force_mode else required_edge,
                win_probability=win_prob,
                model_up_probability=combined_up_prob,
                model_down_probability=combined_down_prob,
                market_probability=market_prob,
                price_to_beat=market.reference_btc_price,
                distance_to_beat=distance_to_beat,
                seconds_remaining=market.seconds_remaining,
                force_entry=force_mode,
                is_reentry=is_reentry,
                timestamp=now,
            )

    def reset_position(self):
        """Called when position is closed."""
        self._in_position = False
        self._position_direction = 0
        self._peak_pnl = 0.0

    def on_position_closed(self, market_id: str, reason: str, pnl: float = 0.0, entry_price: float = 0.0, exit_price: float = 0.0):
        """Track close outcomes to gate re-entry behavior and update historical data."""
        if market_id:
            self._market_last_exit_ts[market_id] = time.time()
            
            # Update trade statistics
            self._update_trade_statistics(pnl, reason)
            
            # Store trade in history
            self._store_trade_history(market_id, reason, pnl, entry_price, exit_price)
            
        if (
            self._config.lockout_after_stop_loss
            and market_id
            and reason.startswith("stop_loss_hit_")
        ):
            self._stop_loss_locked_markets.add(market_id)
            log.info(
                "market_window_locked_after_stop",
                market_id=market_id[:16],
                reason=reason,
            )

    def _update_trade_statistics(self, pnl: float, reason: str):
        """Update trade statistics for pattern recognition."""
        self._total_trades += 1
        
        if pnl > 0:
            self._winning_trades += 1
            self._consecutive_wins += 1
            self._consecutive_losses = 0
        else:
            self._consecutive_losses += 1
            self._consecutive_wins = 0

    def _store_trade_history(self, market_id: str, reason: str, pnl: float, entry_price: float, exit_price: float):
        """Store trade details for historical analysis."""
        trade_record = {
            'timestamp': time.time(),
            'market_id': market_id,
            'reason': reason,
            'pnl': pnl,
            'entry_price': entry_price,
            'exit_price': exit_price,
            'is_profitable': pnl > 0
        }
        self._trade_history.append(trade_record)

    def _analyze_historical_patterns(self, state: AggregatedState, market: Optional[TrackedMarket]) -> dict:
        """Analyze historical patterns to inform current trading decisions."""
        if not self._trade_history:
            return {'confidence_multiplier': 1.0, 'adjustment_reason': 'no_history'}
        
        # Calculate recent performance metrics
        recent_trades = list(self._trade_history)[-20:]  # Last 20 trades
        if not recent_trades:
            return {'confidence_multiplier': 1.0, 'adjustment_reason': 'no_recent_trades'}
        
        recent_pnl = sum(t['pnl'] for t in recent_trades)
        recent_win_rate = sum(1 for t in recent_trades if t['is_profitable']) / len(recent_trades)
        
        # Performance-based adjustments
        if recent_pnl < 0 and len(recent_trades) >= 5:
            # Recent losses - reduce position size
            confidence_mult = max(0.5, 1.0 - (abs(recent_pnl) / 10.0))  # Reduce based on loss magnitude
            return {'confidence_multiplier': confidence_mult, 'adjustment_reason': 'recent_losses'}
        elif recent_win_rate > 0.7:
            # Strong recent performance - could slightly increase position size
            confidence_mult = min(1.3, 1.0 + (recent_win_rate - 0.7) * 2.0)
            return {'confidence_multiplier': confidence_mult, 'adjustment_reason': 'strong_recent_performance'}
        else:
            return {'confidence_multiplier': 1.0, 'adjustment_reason': 'neutral_performance'}

    def _recent_performance_multiplier(self) -> float:
        """Override parent method to use actual performance tracking."""
        if self._total_trades == 0:
            return 1.0
            
        win_rate = self._winning_trades / self._total_trades if self._total_trades > 0 else 0.0
        
        # Adjust based on win rate
        if win_rate > 0.6:
            # Good performance - increase position size slightly
            return min(1.25, 0.75 + win_rate)  # Range: 0.75 to 1.25
        elif win_rate < 0.4:
            # Poor performance - decrease position size
            return max(0.6, win_rate)  # Range: 0.4 to 0.6
        else:
            # Neutral performance
            return 1.0

    def on_position_opened(self, market_id: str):
        """Track event entry count for per-window re-entry controls."""
        if market_id:
            self._event_entry_counts[market_id] = self._event_entry_counts.get(market_id, 0) + 1

    def on_market_resolved(
        self,
        market_id: str,
        reference_price: float,
        final_price: float,
        resolved_ts: float = 0.0,
    ):
        """Feed resolved market outcome back into recent calibration memory."""
        if not market_id or reference_price <= 0 or final_price <= 0:
            return

        snap = self._market_snapshots.pop(market_id, None)
        if not snap:
            return

        outcome_side = "UP" if final_price > reference_price else "DOWN"
        predicted_side = str(snap.get("side", ""))
        key = snap.get("key")
        if not predicted_side or not key:
            return

        correct = predicted_side == outcome_side
        self._append_calibration_event(key, correct)
        self._append_feature_event(
            key=key,
            snapshot=snap,
            resolved_ts=resolved_ts or time.time(),
            outcome_side=outcome_side,
        )
        stats = self._calibration_stats.get(key, {"wins": 0, "total": 0})
        accuracy = (stats["wins"] / stats["total"]) if stats["total"] > 0 else 0.5

        log.info(
            "market_resolution_feedback",
            market_id=market_id[:16],
            predicted=predicted_side,
            outcome=outcome_side,
            correct=correct,
            key=f"{key[0]}/{key[1]}",
            accuracy=f"{accuracy:.2%}",
            sample_count=stats["total"],
            history_samples=len(self._resolved_feature_events),
            final=f"${final_price:,.2f}",
            reference=f"${reference_price:,.2f}",
            resolved_ts=resolved_ts or time.time(),
        )

    def get_model_status(self) -> dict:
        """Return lightweight stats for dashboard/status endpoints."""
        total = 0
        wins = 0
        for stats in self._calibration_stats.values():
            total += int(stats.get("total", 0))
            wins += int(stats.get("wins", 0))
        accuracy = (wins / total) if total > 0 else 0.5
        resolved = len(self._resolved_feature_events)
        return {
            "samples": total,
            "accuracy": accuracy,
            "cells": len(self._calibration_stats),
            "resolved_samples": resolved,
            "entered_events": len([m for m, n in self._event_entry_counts.items() if n > 0]),
        }

    def export_model_state(self) -> dict:
        """Serialize recent model memory for persistence across restarts."""
        calibration_events = [
            {"key": f"{key[0]}|{key[1]}", "correct": bool(correct)}
            for key, correct in self._calibration_events
        ]
        resolved_events = list(self._resolved_feature_events)
        return {
            "version": 2,
            "saved_at": time.time(),
            "calibration_events": calibration_events,
            "resolved_feature_events": resolved_events,
        }

    def load_model_state(self, payload: dict):
        """Restore model memory from persisted state payload."""
        if not isinstance(payload, dict):
            return

        self._calibration_stats.clear()
        self._calibration_events.clear()
        self._resolved_feature_events.clear()

        max_events = max(int(self._config.recent_market_memory), 1)
        raw_calibration_events = payload.get("calibration_events", [])
        if isinstance(raw_calibration_events, list):
            for item in raw_calibration_events[-max_events:]:
                if not isinstance(item, dict):
                    continue
                key_raw = str(item.get("key", ""))
                if "|" not in key_raw:
                    continue
                parts = key_raw.split("|", 1)
                key = (parts[0], parts[1])
                correct = bool(item.get("correct", False))
                self._append_calibration_event(key, correct)

        raw_resolved_events = payload.get("resolved_feature_events", [])
        if isinstance(raw_resolved_events, list):
            for item in raw_resolved_events[-max_events:]:
                if not isinstance(item, dict):
                    continue
                normalized = self._normalize_resolved_sample(item)
                if normalized:
                    self._resolved_feature_events.append(normalized)

        log.info(
            "model_state_loaded",
            calibration_events=len(self._calibration_events),
            resolved_samples=len(self._resolved_feature_events),
        )

    def on_window_transition(self, new_market_id: str):
        """Prune lockouts for stale windows to keep state bounded."""
        if not new_market_id:
            return
        stale = [m for m in self._stop_loss_locked_markets if m != new_market_id]
        for market_id in stale:
            self._stop_loss_locked_markets.discard(market_id)
            self._lockout_log_time.pop(market_id, None)
        stale_entries = [m for m in self._event_entry_counts.keys() if m != new_market_id]
        for market_id in stale_entries:
            self._event_entry_counts.pop(market_id, None)
            self._market_last_exit_ts.pop(market_id, None)

    def _check_entry_price_to_beat(
        self,
        state: AggregatedState,
        market: TrackedMarket,
        now: float,
    ) -> ScalpSignal:
        """Entry model anchored to settlement mechanics: current BTC vs price-to-beat."""
        up_prob_base, _, distance_to_beat, model_sigma = self._estimate_resolution_odds(state, market)
        distance_pct = abs(distance_to_beat) / state.median_price if state.median_price > 0 else 0.0
        calib_key = self._calibration_key(market.seconds_remaining, distance_pct)
        up_prob_model = self._apply_recent_calibration(up_prob_base, calib_key)
        velocity_norm = self._velocity_norm(state)
        momentum_norm = self._momentum_norm(state)
        hist_up_prob, hist_weight, hist_n = self._historical_similarity_up_probability(
            seconds_remaining=market.seconds_remaining,
            distance_pct_abs=distance_pct,
            velocity_norm=velocity_norm,
            momentum_norm=momentum_norm,
            market_up_prob=market.up_price,
        )
        up_prob = self._blend_probability(up_prob_model, hist_up_prob, hist_weight)
        down_prob = 1.0 - up_prob
        win_side = "UP" if up_prob >= down_prob else "DOWN"
        win_prob = up_prob if win_side == "UP" else down_prob
        market_prob = market.up_price if win_side == "UP" else market.down_price
        required_edge = self._required_model_edge(win_prob)
        edge = win_prob - market_prob
        entry_count = self._event_entry_counts.get(market.market_id, 0)
        is_reentry = entry_count > 0
        self._market_snapshots[market.market_id] = {
            "side": win_side,
            "key": calib_key,
            "up_prob_base": up_prob_base,
            "up_prob_model": up_prob_model,
            "up_prob_final": up_prob,
            "down_prob_final": down_prob,
            "win_prob": win_prob,
            "market_up_prob": market.up_price,
            "market_down_prob": market.down_price,
            "distance_pct_abs": distance_pct,
            "velocity_norm": velocity_norm,
            "momentum_norm": momentum_norm,
            "seconds_remaining": market.seconds_remaining,
            "historical_up_prob": hist_up_prob,
            "historical_weight": hist_weight,
            "historical_effective_n": hist_n,
            "updated_at": now,
        }

        force_mode = (
            self._config.enter_every_event
            and not is_reentry
            and market.seconds_remaining <= self._config.forced_entry_deadline_seconds
        )

        model_direction = 1 if win_side == "UP" else -1
        if (
            self._config.ensemble_momentum_conflict_filter_enabled
            and
            state.direction != 0
            and state.direction != model_direction
            and win_prob < self._config.high_win_prob_threshold
            and not force_mode
        ):
            return self._no_entry(
                now,
                reason="model_momentum_conflict",
                direction=state.direction,
                model_side=win_side,
                win_prob=f"{win_prob:.2%}",
                remaining=f"{market.seconds_remaining:.0f}s",
            )

        # Timing gate: wait for stronger confirmation unless this is forced-entry mode.
        timing = self._entry_timing_decision(
            win_prob=win_prob,
            market_prob=market_prob,
            edge=edge,
            seconds_remaining=market.seconds_remaining,
        )
        entry_ready_remaining = self._effective_entry_ready_remaining(win_prob)
        if self._config.ensemble_timing_wait_filter_enabled and not force_mode and timing["should_wait"]:
            return self._no_entry(
                now,
                reason="timing_permutation_wait",
                win_prob=f"{win_prob:.2%}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                now_score=f"{timing['now_score']:.4f}",
                best_score=f"{timing['best_score']:.4f}",
                wait_seconds=f"{timing['wait_seconds']:.0f}s",
                remaining=f"{market.seconds_remaining:.0f}s",
                model_side=win_side,
            )
        if (
            self._config.ensemble_timing_wait_filter_enabled
            and not force_mode
            and market.seconds_remaining > entry_ready_remaining
        ):
            return self._no_entry(
                now,
                reason="timing_wait_for_better_entry",
                win_prob=f"{win_prob:.2%}",
                ready_when_remaining=f"{entry_ready_remaining:.0f}s",
                remaining=f"{market.seconds_remaining:.0f}s",
                model_side=win_side,
            )

        min_prob_required = (
            self._config.forced_entry_min_probability
            if force_mode
            else (
                max(self._config.min_win_probability, self._config.reentry_min_win_probability)
                if is_reentry
                else self._config.min_win_probability
            )
        )
        if win_prob < min_prob_required:
            return self._no_entry(
                now,
                reason="win_probability_too_low",
                win_prob=f"{win_prob:.2%}",
                min_win_prob=f"{min_prob_required:.2%}",
                price_to_beat=f"${market.reference_btc_price:,.2f}",
                btc_price=f"${state.median_price:,.2f}",
                delta=f"${distance_to_beat:+.2f}",
                remaining=f"{market.seconds_remaining:.0f}s",
            )

        # Even in force_mode, require a minimum edge floor to avoid
        # entering when the model has zero or negative edge.
        effective_required_edge = required_edge if not force_mode else max(required_edge * 0.5, 0.02)
        if edge < effective_required_edge:
            return self._no_entry(
                now,
                reason="edge_below_model_threshold",
                win_prob=f"{win_prob:.2%}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                required_edge=f"{effective_required_edge:.2%}",
                model_side=win_side,
                remaining=f"{market.seconds_remaining:.0f}s",
                force_mode=force_mode,
            )

        size_factor = self._size_factor_from_probability(win_prob)
        kelly_factor = self._kelly_size_factor(win_prob, market_prob)
        size_factor = self._blend_size_factors(size_factor, kelly_factor)
        if edge >= self._config.high_edge_threshold_pct:
            size_factor = min(1.0, size_factor + self._config.high_edge_size_boost)
        if force_mode:
            size_factor = max(size_factor, self._config.forced_entry_min_size_fraction)
        target_size_usd = self._apply_trade_size_limits(self._risk.max_position_size_usd * size_factor)

        self._last_signal_time = now
        self._position_direction = model_direction

        # Apply signal flip if configured
        if self._config.flip_signal:
            # Flip the win_side: UP becomes DOWN, DOWN becomes UP
            flipped_win_side = "DOWN" if win_side == "UP" else "UP"
            token_id = market.up_token_id if flipped_win_side == "UP" else market.down_token_id
            token_price = market.up_price if flipped_win_side == "UP" else market.down_price
            signal_type = SignalType.BUY_UP if flipped_win_side == "UP" else SignalType.BUY_DOWN
            
            log.info(
                "odds_signal",
                market_id=market.market_id[:16],
                side=f"{win_side}_flipped_to_{flipped_win_side}",
                win_prob=f"{win_prob:.2%}",
                model_up=f"{up_prob_model:.2%}",
                hist_up=f"{hist_up_prob:.2%}",
                hist_weight=f"{hist_weight:.2f}",
                hist_effective_n=f"{hist_n:.2f}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                required_edge=f"{required_edge:.2%}",
                force_mode=force_mode,
                reentry=is_reentry,
                entries=entry_count,
                price_to_beat=f"${market.reference_btc_price:,.2f}",
                btc_price=f"${state.median_price:,.2f}",
                delta=f"${distance_to_beat:+.2f}",
                sigma=f"${model_sigma:.2f}",
                remaining=f"{market.seconds_remaining:.0f}s",
                entry_score=f"{timing['now_score']:.4f}",
                kelly_factor=f"{kelly_factor:.2f}",
                size_factor=f"{size_factor:.2f}",
                size_target=target_size_usd,
            )

            return ScalpSignal(
                signal_type=signal_type,
                token_id=token_id,
                market_id=market.market_id,
                price=token_price,
                size=target_size_usd,
                confidence=min(1.0, max(state.confidence, win_prob)),
                reason="event_forced_entry_flipped" if force_mode else ("event_reentry_flipped" if is_reentry else "price_to_beat_model_flipped"),
                btc_price=state.median_price,
                btc_momentum=state.momentum,
                edge_pct=edge,
                required_edge_pct=0.0 if force_mode else required_edge,
                win_probability=win_prob,
                model_up_probability=up_prob,
                model_down_probability=down_prob,
                market_probability=market_prob,
                price_to_beat=market.reference_btc_price,
                distance_to_beat=distance_to_beat,
                seconds_remaining=market.seconds_remaining,
                force_entry=force_mode,
                is_reentry=is_reentry,
                timestamp=now,
            )
        else:
            token_id = market.up_token_id if win_side == "UP" else market.down_token_id
            token_price = market.up_price if win_side == "UP" else market.down_price
            signal_type = SignalType.BUY_UP if win_side == "UP" else SignalType.BUY_DOWN

            log.info(
                "odds_signal",
                market_id=market.market_id[:16],
                side=win_side,
                win_prob=f"{win_prob:.2%}",
                model_up=f"{up_prob_model:.2%}",
                hist_up=f"{hist_up_prob:.2%}",
                hist_weight=f"{hist_weight:.2f}",
                hist_effective_n=f"{hist_n:.2f}",
                market_prob=f"{market_prob:.2%}",
                edge=f"{edge:.2%}",
                required_edge=f"{required_edge:.2%}",
                force_mode=force_mode,
                reentry=is_reentry,
                entries=entry_count,
                price_to_beat=f"${market.reference_btc_price:,.2f}",
                btc_price=f"${state.median_price:,.2f}",
                delta=f"${distance_to_beat:+.2f}",
                sigma=f"${model_sigma:.2f}",
                remaining=f"{market.seconds_remaining:.0f}s",
                entry_score=f"{timing['now_score']:.4f}",
                kelly_factor=f"{kelly_factor:.2f}",
                size_factor=f"{size_factor:.2f}",
                size_target=target_size_usd,
            )

            return ScalpSignal(
                signal_type=signal_type,
                token_id=token_id,
                market_id=market.market_id,
                price=token_price,
                size=target_size_usd,
                confidence=min(1.0, max(state.confidence, win_prob)),
                reason="event_forced_entry" if force_mode else ("event_reentry" if is_reentry else "price_to_beat_model"),
                btc_price=state.median_price,
                btc_momentum=state.momentum,
                edge_pct=edge,
                required_edge_pct=0.0 if force_mode else required_edge,
                win_probability=win_prob,
                model_up_probability=up_prob,
                model_down_probability=down_prob,
                market_probability=market_prob,
                price_to_beat=market.reference_btc_price,
                distance_to_beat=distance_to_beat,
                seconds_remaining=market.seconds_remaining,
                force_entry=force_mode,
                is_reentry=is_reentry,
                timestamp=now,
            )

    def _estimate_resolution_odds(self, state: AggregatedState, market: TrackedMarket) -> tuple[float, float, float, float]:
        """Estimate UP/DOWN resolution odds from current BTC, reference BTC, and time left."""
        current = state.median_price
        reference = market.reference_btc_price
        remaining = max(market.seconds_remaining, 1.0)
        distance = current - reference

        # Uncertainty shrinks as the window approaches expiry.
        remaining_ratio = min(max(remaining / 300.0, 0.02), 1.0)
        sigma_abs = max(
            current * self._config.odds_volatility_pct_5m * math.sqrt(remaining_ratio),
            current * 0.00015,
        )

        # Drift adjustments: near-term velocity/momentum can tilt the base distance.
        velocity_push = state.velocity * min(remaining, 20.0)
        momentum_push = state.momentum * min(remaining, 10.0)
        adjusted_distance = distance + (0.35 * velocity_push) + (0.10 * momentum_push)

        score = max(min(adjusted_distance / sigma_abs, 8.0), -8.0)
        up_prob = 1.0 / (1.0 + math.exp(-score))
        down_prob = 1.0 - up_prob
        return up_prob, down_prob, distance, sigma_abs

    def _technical_indicator_signal(self, state: AggregatedState, market: TrackedMarket) -> tuple[float, float]:
        """Generate signal based on technical indicators."""
        # Simple RSI-based signal
        # This would need access to historical price data to calculate RSI
        # For now, using a simplified approach based on current price vs reference
        
        if market.reference_btc_price <= 0 or state.median_price <= 0:
            return 0.5, 0.5  # Neutral signal if no reference price
        
        price_change_pct = (state.median_price - market.reference_btc_price) / market.reference_btc_price
        
        # If price is significantly above reference, signal DOWN
        # If price is significantly below reference, signal UP
        if price_change_pct > 0.005:  # More than 0.5% above reference
            # Signal DOWN (price might revert)
            up_prob = max(0.1, 0.5 - price_change_pct * 100)  # Reduce UP probability
            down_prob = 1.0 - up_prob
        elif price_change_pct < -0.005:  # More than 0.5% below reference
            # Signal UP (price might revert)
            up_prob = min(0.9, 0.5 + abs(price_change_pct) * 100)  # Increase UP probability
            down_prob = 1.0 - up_prob
        else:
            # Near reference price - neutral signal
            up_prob = 0.5
            down_prob = 0.5
            
        return up_prob, down_prob

    def _volume_based_signal(self, state: AggregatedState, market: TrackedMarket) -> tuple[float, float]:
        """Generate signal based on volume patterns."""
        # Placeholder for volume-based signal
        # This would need access to volume data
        # For now, return neutral signal
        return 0.5, 0.5

    def _sentiment_based_signal(self, state: AggregatedState, market: TrackedMarket) -> tuple[float, float]:
        """Generate signal based on market sentiment."""
        # This would connect to news/sentiment feeds
        # For now, using a simulated approach based on market conditions
        # In a full implementation, this would connect to news APIs
        
        # Simulate sentiment based on recent price movements and market conditions
        if hasattr(state, 'velocity') and state.velocity is not None:
            # If price is moving rapidly in one direction, sentiment might follow
            velocity_pct = state.velocity / state.median_price if state.median_price > 0 else 0
            if abs(velocity_pct) > 0.001:  # 0.1% per second threshold
                if velocity_pct > 0:
                    # Positive momentum suggests bullish sentiment
                    up_prob = min(0.7, 0.5 + abs(velocity_pct) * 50)  # Amplify slightly
                    down_prob = 1.0 - up_prob
                else:
                    # Negative momentum suggests bearish sentiment
                    down_prob = min(0.7, 0.5 + abs(velocity_pct) * 50)  # Amplify slightly
                    up_prob = 1.0 - down_prob
                return up_prob, down_prob
        
        # If no strong momentum, return neutral
        return 0.5, 0.5

    def _news_sentiment_signal(self, state: AggregatedState, market: TrackedMarket) -> tuple[float, float]:
        """Generate signal based on news sentiment."""
        try:
            # Get external signals asynchronously
            # Since this is called from a sync method, we'll use a simplified approach
            # In a full implementation, this would be refactored to be async
            import asyncio
            try:
                loop = asyncio.get_running_loop()
            except RuntimeError:
                # No running loop, create a temporary one
                import threading
                def run_async():
                    loop = asyncio.new_event_loop()
                    asyncio.set_event_loop(loop)
                    try:
                        external_signals = asyncio.run(self._external_data_integrator.get_external_signals())
                        return external_signals
                    finally:
                        loop.close()
                
                # For now, return neutral signal to avoid complexity
                # In production, this would be properly integrated
                return 0.5, 0.5
            else:
                # There's already a running loop, return neutral for now
                return 0.5, 0.5
        except Exception:
            # On any error, return neutral signal
            return 0.5, 0.5

    def _combine_signals(self, primary_up: float, primary_down: float, 
                        tech_up: float, tech_down: float,
                        vol_up: float, vol_down: float,
                        sent_up: float, sent_down: float,
                        news_up: float = 0.5, news_down: float = 0.5) -> tuple[float, float]:
        """Combine multiple signals using weighted average."""
        # Define weights for each signal source
        # These could be adjusted based on historical performance
        primary_weight = 0.35
        tech_weight = 0.25
        vol_weight = 0.15
        sent_weight = 0.15
        news_weight = 0.10  # News gets lower weight initially
        
        # Combine probabilities
        combined_up = (primary_up * primary_weight + 
                      tech_up * tech_weight + 
                      vol_up * vol_weight + 
                      sent_up * sent_weight +
                      news_up * news_weight)
        
        combined_down = (primary_down * primary_weight + 
                        tech_down * tech_weight + 
                        vol_down * vol_weight + 
                        sent_down * sent_weight +
                        news_down * news_weight)
        
        # Normalize to ensure they sum to 1.0
        total = combined_up + combined_down
        if total > 0:
            combined_up = combined_up / total
            combined_down = combined_down / total
        else:
            combined_up, combined_down = 0.5, 0.5
            
        return combined_up, combined_down

    def _required_model_edge(self, win_prob: float) -> float:
        """Relax edge requirement when model probability is very high."""
        base = self._config.min_edge_pct
        high_threshold = self._config.high_win_prob_threshold
        high_floor = self._config.high_win_prob_min_edge_pct
        if win_prob <= high_threshold:
            return base
        span = max(1.0 - high_threshold, 1e-6)
        blend = min(max((win_prob - high_threshold) / span, 0.0), 1.0)
        return base + (high_floor - base) * blend

    def _size_factor_from_probability(self, win_prob: float) -> float:
        """Map win probability to position size fraction [min_size_fraction, 1.0]."""
        floor = min(max(self._config.min_size_fraction_at_threshold, 0.05), 1.0)
        min_prob = min(max(self._config.min_win_probability, 0.50), 0.99)
        span = max(1.0 - min_prob, 1e-6)
        normalized = min(max((win_prob - min_prob) / span, 0.0), 1.0)
        base_size = floor + (1.0 - floor) * normalized
        
        # Adjust for recent performance (placeholder - would need actual performance tracking)
        recent_performance_multiplier = self._recent_performance_multiplier()
        
        return base_size * recent_performance_multiplier

    def _kelly_size_factor(self, win_prob: float, market_prob: float) -> float:
        """Estimate Kelly fraction for binary contracts and clamp to [0,1]."""
        p = min(max(win_prob, 0.001), 0.999)
        c = min(max(market_prob, 0.001), 0.999)
        edge = p - c
        if edge <= 0:
            return 0.0
        full_kelly = edge / max(1.0 - c, self._EPS)
        scaled = full_kelly * max(self._config.kelly_size_scale, 0.0)
        
        # Adjust Kelly sizing based on confidence in the edge
        confidence_adjustment = min(win_prob / max(c, 0.001), 2.0)  # Cap at 2x
        return min(max(scaled * confidence_adjustment, 0.0), 1.0)

    def _recent_performance_multiplier(self) -> float:
        """Adjust position size based on recent performance."""
        # Placeholder for actual performance tracking
        # In a full implementation, this would track recent trades
        # and adjust sizing based on win/loss ratio
        # For now, return 1.0 as baseline
        return 1.0

    def _volatility_adjusted_size(self, base_size: float, state: AggregatedState) -> float:
        """Adjust position size based on current market volatility."""
        # Calculate volatility based on recent price movements
        # Higher volatility might warrant smaller positions
        if hasattr(state, 'volatility') and state.volatility is not None:
            # Reduce position size as volatility increases
            vol_factor = 1.0 / (1.0 + state.volatility * 10)  # Adjust multiplier as needed
            return base_size * vol_factor
        return base_size

    def _time_based_size_adjustment(self, base_size: float) -> float:
        """Adjust position size based on time of day or market conditions."""
        import datetime
        current_hour = datetime.datetime.now().hour
        
        # Example: reduce position size during low-volume hours
        low_volume_hours = [2, 3, 4, 5]  # Early morning hours
        if current_hour in low_volume_hours:
            return base_size * 0.7  # Reduce by 30% during low volume
        
        # Example: increase position size during high-volume hours
        high_volume_hours = [8, 9, 10, 13, 14, 15]  # Active trading hours
        if current_hour in high_volume_hours:
            return min(base_size * 1.2, 1.0)  # Increase by 20%, capped at 1.0
        
        return base_size

    def _blend_size_factors(self, prob_size_factor: float, kelly_factor: float) -> float:
        """Enhanced blend with additional factors."""
        blend = min(max(self._config.kelly_size_weight, 0.0), 1.0)
        mixed = (1.0 - blend) * prob_size_factor + blend * kelly_factor
        floor = min(max(self._config.min_size_fraction_at_threshold * 0.6, 0.10), 1.0)
        
        # Apply recent performance adjustment
        performance_adj = self._recent_performance_multiplier()
        mixed = mixed * performance_adj
        
        return min(max(mixed, floor), 1.0)

    def _dynamic_exit_probability_floor(self, seconds_remaining: float) -> float:
        """Raise hold-quality threshold as expiry approaches."""
        base = min(max(self._config.exit_min_win_probability, 0.01), 0.99)
        near_floor = min(max(self._config.exit_prob_floor_near_expiry, base), 0.99)
        remaining_ratio = min(max(seconds_remaining / self._EVENT_WINDOW_SECONDS, 0.0), 1.0)
        urgency = 1.0 - remaining_ratio
        return base + (near_floor - base) * urgency

    def _entry_timing_decision(
        self,
        win_prob: float,
        market_prob: float,
        edge: float,
        seconds_remaining: float,
    ) -> dict[str, float | bool]:
        """Run lightweight wait-vs-enter permutations and return timing decision."""
        now_score = self._entry_score(win_prob, market_prob, edge, seconds_remaining, delay_seconds=0.0)
        best_score = now_score
        best_delay = 0.0

        max_wait = max(float(self._config.timing_max_wait_seconds), 0.0)
        step = max(float(self._config.timing_step_seconds), 1.0)
        delay = step
        while delay <= max_wait:
            if delay >= (seconds_remaining - 45.0):
                break
            score = self._entry_score(win_prob, market_prob, edge, seconds_remaining, delay_seconds=delay)
            if score > best_score:
                best_score = score
                best_delay = delay
            delay += step

        if best_delay <= 0:
            return {
                "should_wait": False,
                "wait_seconds": 0.0,
                "now_score": now_score,
                "best_score": best_score,
            }

        improvement = best_score - now_score
        threshold = max(self._config.timing_min_improvement_pct, 0.0)
        relative_improvement = improvement / max(abs(now_score), 0.01)
        should_wait = (
            improvement > 0
            and relative_improvement >= threshold
            and seconds_remaining > (self._config.forced_entry_deadline_seconds + best_delay)
        )
        return {
            "should_wait": should_wait,
            "wait_seconds": best_delay,
            "now_score": now_score,
            "best_score": best_score,
        }

    def _entry_score(
        self,
        win_prob: float,
        market_prob: float,
        edge: float,
        seconds_remaining: float,
        delay_seconds: float,
    ) -> float:
        """Score an entry time candidate. Higher is better."""
        rem = max(seconds_remaining - delay_seconds, 1.0)
        rem_ratio = min(max(rem / self._EVENT_WINDOW_SECONDS, 0.0), 1.0)
        certainty_boost = 1.0 + (1.0 - rem_ratio) * 0.45
        projected_prob = 0.5 + ((win_prob - 0.5) * certainty_boost)
        projected_prob = min(max(projected_prob, 0.01), 0.99)
        projected_edge = projected_prob - market_prob

        # Waiting reduces fill opportunity; account for this.
        fill_decay = 1.0 - min(max(delay_seconds / max(self._EVENT_WINDOW_SECONDS, 1.0), 0.0), 0.40)
        urgency = 1.0 if rem <= self._config.forced_entry_deadline_seconds else 0.90
        score = max(projected_edge, edge) * fill_decay * urgency
        return score

    def _recommended_entry_remaining(self, win_prob: float) -> float:
        """Return maximum remaining seconds where entry is allowed for this probability."""
        if win_prob >= 0.92:
            return 295.0
        if win_prob >= 0.86:
            return 250.0
        if win_prob >= 0.78:
            return 210.0
        return float(self._config.forced_entry_deadline_seconds)

    def _effective_entry_ready_remaining(self, win_prob: float) -> float:
        """Apply optional override to dynamic ready-remaining calculation."""
        override = float(self._config.ensemble_entry_ready_remaining_override_seconds or 0)
        if override > 0:
            return min(max(override, 0.0), self._EVENT_WINDOW_SECONDS)
        return self._recommended_entry_remaining(win_prob)

    def _calibration_key(self, seconds_remaining: float, distance_pct_abs: float) -> tuple[str, str]:
        return (
            self._time_bucket_label(seconds_remaining),
            self._distance_bucket_label(distance_pct_abs),
        )

    @staticmethod
    def _time_bucket_label(seconds_remaining: float) -> str:
        rem = max(0.0, seconds_remaining)
        if rem >= 240:
            return "t240_300"
        if rem >= 180:
            return "t180_239"
        if rem >= 120:
            return "t120_179"
        if rem >= 60:
            return "t060_119"
        return "t000_059"

    @staticmethod
    def _distance_bucket_label(distance_pct_abs: float) -> str:
        d = max(0.0, distance_pct_abs)
        if d < 0.0003:
            return "d_tiny"
        if d < 0.0008:
            return "d_small"
        if d < 0.0015:
            return "d_mid"
        return "d_large"

    def _apply_recent_calibration(self, up_prob_base: float, key: tuple[str, str]) -> float:
        """Adjust base probability with recent empirical accuracy for this feature bucket."""
        stats = self._calibration_stats.get(key)
        if not stats or stats.get("total", 0) <= 0:
            return up_prob_base

        total = max(int(stats.get("total", 0)), 0)
        wins = max(int(stats.get("wins", 0)), 0)
        acc = wins / total if total > 0 else 0.5
        confidence_weight = min(total / 20.0, 1.0) * min(max(self._config.calibration_strength, 0.0), 1.0)
        correction = (acc - 0.5) * 2.0 * confidence_weight  # [-w, +w]

        centered = up_prob_base - 0.5
        adjusted = 0.5 + (centered * (1.0 + correction))
        return min(max(adjusted, 0.01), 0.99)

    def _append_calibration_event(self, key: tuple[str, str], correct: bool):
        """Maintain recency-bounded calibration stats."""
        max_events = max(int(self._config.recent_market_memory), 1)
        while len(self._calibration_events) >= max_events:
            old_key, old_correct = self._calibration_events.popleft()
            old_stats = self._calibration_stats.get(old_key)
            if not old_stats:
                continue
            old_stats["total"] = max(old_stats.get("total", 0) - 1, 0)
            old_stats["wins"] = max(old_stats.get("wins", 0) - (1 if old_correct else 0), 0)
            if old_stats["total"] <= 0:
                self._calibration_stats.pop(old_key, None)

        self._calibration_events.append((key, bool(correct)))
        stats = self._calibration_stats.setdefault(key, {"wins": 0, "total": 0})
        stats["total"] += 1
        if correct:
            stats["wins"] += 1

    def _velocity_norm(self, state: AggregatedState) -> float:
        """Normalize velocity to [-1, 1] range based on typical BTC movement.

        Velocity is price change per second. For BTC, a 0.01% move per second
        is significant, so we normalize around that scale.
        """
        if state.median_price <= 0:
            return 0.0
        # Convert to percentage per second, then scale
        velocity_pct = state.velocity / state.median_price
        # A 0.01% per second velocity maps to ~1.0 normalized
        # Clamp to [-1, 1] range
        return max(min(velocity_pct / 0.0001, 1.0), -1.0)

    def _momentum_norm(self, state: AggregatedState) -> float:
        """Normalize momentum to [-1, 1] range based on typical BTC acceleration.

        Momentum is acceleration of price change. We normalize similarly to velocity
        but with a smaller scale factor since acceleration is second-order.
        """
        if state.median_price <= 0:
            return 0.0
        # Convert to percentage per second squared, then scale
        momentum_pct = state.momentum / state.median_price
        # A 0.001% per second^2 momentum maps to ~1.0 normalized
        # Clamp to [-1, 1] range
        return max(min(momentum_pct / 0.00001, 1.0), -1.0)

    def _historical_similarity_up_probability(
        self,
        seconds_remaining: float,
        distance_pct_abs: float,
        velocity_norm: float,
        momentum_norm: float,
        market_up_prob: float,
    ) -> tuple[float, float, float]:
        """Find similar historical market windows and return blended UP probability.

        Uses K-nearest-neighbors approach on feature space to find similar past
        resolved markets. Returns (up_probability, weight, effective_sample_count).

        Weight is based on similarity and sample count. Higher weight means more
        confidence in the historical estimate.
        """
        if not self._resolved_feature_events:
            return 0.5, 0.0, 0.0

        # Feature vector for current market
        current_features = (
            seconds_remaining / 300.0,  # Normalize to [0, 1]
            distance_pct_abs,
            velocity_norm,
            momentum_norm,
            market_up_prob,
        )

        # Calculate similarity scores to all historical events
        similarities = []
        for event in self._resolved_feature_events:
            if not isinstance(event, dict):
                continue

            # Extract historical features
            hist_remaining = float(event.get("seconds_remaining", 300)) / 300.0
            hist_distance = float(event.get("distance_pct_abs", 0))
            hist_velocity = float(event.get("velocity_norm", 0))
            hist_momentum = float(event.get("momentum_norm", 0))
            hist_market_prob = float(event.get("market_up_prob", 0.5))

            # Euclidean distance in feature space
            dist = (
                (current_features[0] - hist_remaining) ** 2 +
                (current_features[1] - hist_distance) ** 2 * 100 +  # Scale up distance
                (current_features[2] - hist_velocity) ** 2 +
                (current_features[3] - hist_momentum) ** 2 +
                (current_features[4] - hist_market_prob) ** 2 * 10  # Scale up market prob
            )

            # Convert distance to similarity (inverse, with smoothing)
            similarity = 1.0 / (1.0 + dist)

            # Get outcome (1 = UP won, 0 = DOWN won)
            outcome = 1.0 if event.get("outcome_side") == "UP" else 0.0

            # Apply recency decay
            event_time = float(event.get("resolved_ts", 0))
            age_seconds = time.time() - event_time
            half_life = self._config.history_half_life_minutes * 60.0
            recency_weight = 2.0 ** (-age_seconds / max(half_life, 1.0))

            similarities.append((similarity * recency_weight, outcome, recency_weight))

        if not similarities:
            return 0.5, 0.0, 0.0

        # Get K nearest neighbors
        k = min(self._config.history_knn_neighbors, len(similarities))
        top_k = nlargest(k, similarities, key=lambda x: x[0])

        # Weighted average of outcomes
        total_weight = sum(s[0] for s in top_k)
        if total_weight <= 0:
            return 0.5, 0.0, 0.0

        weighted_outcome = sum(s[0] * s[1] for s in top_k) / total_weight

        # Effective sample count (lower when weights are concentrated)
        effective_n = (total_weight ** 2) / sum(s[0] ** 2 for s in top_k) if total_weight > 0 else 0

        # Blend weight based on effective sample count
        min_samples = self._config.history_min_effective_samples
        blend_weight = min(effective_n / max(min_samples, 1.0), 1.0) * self._config.history_blend_max

        return weighted_outcome, blend_weight, effective_n

    def _blend_probability(
        self,
        model_prob: float,
        historical_prob: float,
        historical_weight: float,
    ) -> float:
        """Blend model probability with historical similarity probability.

        Args:
            model_prob: Probability from the price-to-beat model
            historical_prob: Probability from historical similarity matching
            historical_weight: Weight for historical probability [0, 1]

        Returns:
            Blended probability
        """
        # Clamp weight to [0, 1]
        weight = max(min(historical_weight, 1.0), 0.0)

        # Weighted blend
        blended = model_prob * (1.0 - weight) + historical_prob * weight

        # Ensure result is in valid probability range
        return max(min(blended, 0.99), 0.01)

    def _normalize_resolved_sample(self, item: dict) -> Optional[dict]:
        """Normalize a resolved market sample for historical similarity matching.

        Ensures all required fields are present and valid.
        """
        if not isinstance(item, dict):
            return None

        required_fields = ["seconds_remaining", "distance_pct_abs", "outcome_side"]
        if not all(f in item for f in required_fields):
            return None

        try:
            return {
                "seconds_remaining": float(item.get("seconds_remaining", 300)),
                "distance_pct_abs": float(item.get("distance_pct_abs", 0)),
                "velocity_norm": float(item.get("velocity_norm", 0)),
                "momentum_norm": float(item.get("momentum_norm", 0)),
                "market_up_prob": float(item.get("market_up_prob", 0.5)),
                "outcome_side": str(item.get("outcome_side", "UP")).upper(),
                "resolved_ts": float(item.get("resolved_ts", time.time())),
            }
        except (ValueError, TypeError):
            return None

    def _append_feature_event(
        self,
        key: tuple[str, str],
        snapshot: dict,
        resolved_ts: float,
        outcome_side: str,
    ):
        """Append a resolved market's features to the historical similarity database."""
        event = {
            "key": f"{key[0]}|{key[1]}",
            "seconds_remaining": float(snapshot.get("seconds_remaining", 300)),
            "distance_pct_abs": float(snapshot.get("distance_pct_abs", 0)),
            "velocity_norm": float(snapshot.get("velocity_norm", 0)),
            "momentum_norm": float(snapshot.get("momentum_norm", 0)),
            "market_up_prob": float(snapshot.get("market_up_prob", 0.5)),
            "outcome_side": outcome_side,
            "resolved_ts": resolved_ts,
        }

        max_events = max(int(self._config.recent_market_memory), 1)
        while len(self._resolved_feature_events) >= max_events:
            self._resolved_feature_events.popleft()

        self._resolved_feature_events.append(event)

    def _no_entry(self, now: float, reason: str, **fields) -> ScalpSignal:
        """Return a NONE signal and emit throttled diagnostics."""
        market_key = str(fields.get("market_id", ""))
        entry_key = (reason, market_key)
        should_log = (
            entry_key != self._last_entry_gate_key
            or (now - self._last_entry_gate_log_time) >= self._entry_gate_log_interval_seconds
        )
        if should_log:
            self._last_entry_gate_key = entry_key
            self._last_entry_gate_log_time = now
            log.info("entry_gate", reason=reason, **fields)
        return ScalpSignal(signal_type=SignalType.NONE, reason=reason, timestamp=now)
