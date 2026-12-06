"""
Multi-source BTC price aggregator.
Combines Binance, Coinbase, Bybit, Chainlink into a single median price.
Uses ring buffers for zero-allocation tick storage.
Computes momentum, velocity, and direction in real-time.
"""

import time
import numpy as np
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional, Dict, List
from utils.logger import get_logger

log = get_logger("aggregator")


@dataclass
class PriceTick:
    """Single price tick from any source."""
    source: str
    price: float
    timestamp: float
    volume: float


@dataclass
class AggregatedState:
    """Current aggregated BTC price state."""
    median_price: float = 0.0
    velocity: float = 0.0          # Price change per second
    momentum: float = 0.0          # Acceleration of price change
    direction: int = 0             # +1 up, -1 down, 0 neutral
    confidence: float = 0.0        # 0-1 confidence in direction
    sources_active: int = 0
    last_update: float = 0.0
    reference_price: float = 0.0   # Price at start of current market period


class PriceAggregator:
    """Aggregates BTC price from multiple exchange feeds.

    Speed optimizations:
    - Ring buffer (deque) for tick history - no memory allocation
    - Incremental EMA updates - O(1) per tick
    - Numpy for fast median calculation
    - Pre-allocated arrays where possible
    """

    def __init__(
        self,
        buffer_size: int = 600,
        ema_fast_seconds: int = 5,
        ema_slow_seconds: int = 15,
        momentum_window: int = 10,
    ):
        self._buffer_size = buffer_size
        self._ema_fast_alpha = 2.0 / (ema_fast_seconds + 1)
        self._ema_slow_alpha = 2.0 / (ema_slow_seconds + 1)
        self._momentum_window = momentum_window

        # Per-source latest prices
        self._source_prices: Dict[str, float] = {}
        self._source_times: Dict[str, float] = {}

        # Ring buffer of aggregated ticks
        self._tick_buffer: deque = deque(maxlen=buffer_size)

        # EMA state - updated incrementally
        self._ema_fast: float = 0.0
        self._ema_slow: float = 0.0
        self._ema_initialized: bool = False

        # Momentum tracking
        self._velocity_buffer: deque = deque(maxlen=momentum_window)

        # Current state
        self.state = AggregatedState()

        # Callbacks
        self._on_state_change: Optional[Callable] = None
        self._on_direction_change: Optional[Callable] = None

        # Reference price for market period
        self._reference_price: float = 0.0

    def on_state_change(self, callback: Callable):
        """Called on every aggregated price update."""
        self._on_state_change = callback

    def on_direction_change(self, callback: Callable):
        """Called when BTC direction changes (UP <-> DOWN)."""
        self._on_direction_change = callback

    def set_reference_price(self, price: float):
        """Set the reference price for the current market period."""
        self._reference_price = price
        self.state.reference_price = price
        log.info("reference_price_set", price=price)

    async def on_tick(self, source: str, price: float, timestamp: float, volume: float):
        """Process a price tick from any source. Called by feed callbacks."""
        now = time.time()

        # Update source price
        self._source_prices[source] = price
        self._source_times[source] = now

        # Calculate median from all active sources (active = updated in last 10s)
        active_prices = [
            p for s, p in self._source_prices.items()
            if now - self._source_times.get(s, 0) < 10.0
        ]

        if not active_prices:
            return

        # Median price - resistant to single-source anomalies
        median_price = float(np.median(active_prices))

        # Store tick
        tick = PriceTick(source=source, price=median_price, timestamp=now, volume=volume)
        self._tick_buffer.append(tick)

        # Update EMAs incrementally
        if not self._ema_initialized:
            self._ema_fast = median_price
            self._ema_slow = median_price
            self._ema_initialized = True
        else:
            self._ema_fast = self._ema_fast_alpha * median_price + (1 - self._ema_fast_alpha) * self._ema_fast
            self._ema_slow = self._ema_slow_alpha * median_price + (1 - self._ema_slow_alpha) * self._ema_slow

        # Calculate velocity (price change per second)
        velocity = 0.0
        if len(self._tick_buffer) >= 2:
            prev = self._tick_buffer[-2]
            dt = now - prev.timestamp
            if dt > 0:
                velocity = (median_price - prev.price) / dt

        self._velocity_buffer.append(velocity)

        # Calculate momentum (acceleration)
        momentum = 0.0
        if len(self._velocity_buffer) >= 2:
            velocities = list(self._velocity_buffer)
            momentum = velocities[-1] - velocities[0]

        # Determine direction
        old_direction = self.state.direction
        direction = 0
        confidence = 0.0

        # EMA crossover signal
        ema_diff = self._ema_fast - self._ema_slow
        ema_signal = 1 if ema_diff > 0 else (-1 if ema_diff < 0 else 0)

        # Velocity signal
        vel_signal = 1 if velocity > 0 else (-1 if velocity < 0 else 0)

        # Momentum signal
        mom_signal = 1 if momentum > 0 else (-1 if momentum < 0 else 0)

        # Reference price signal (are we above or below start?)
        ref_signal = 0
        if self._reference_price > 0:
            ref_diff = median_price - self._reference_price
            ref_signal = 1 if ref_diff > 0 else (-1 if ref_diff < 0 else 0)

        # Weighted vote
        # Reference price gets higher weight (0.3) as it's the settlement source
        signals = [
            (ema_signal, 0.3),
            (ref_signal, 0.3),      # Increased from 0.2 - settlement source
            (vel_signal, 0.2),      # Decreased from 0.25
            (mom_signal, 0.2),      # Decreased from 0.25
        ]
        weighted_sum = sum(s * w for s, w in signals)
        total_weight = sum(w for _, w in signals)

        if total_weight > 0:
            score = weighted_sum / total_weight
            if score > 0.2:
                direction = 1
                confidence = min(abs(score), 1.0)
            elif score < -0.2:
                direction = -1
                confidence = min(abs(score), 1.0)
            else:
                direction = 0
                confidence = 0.0

        # Update state
        self.state.median_price = median_price
        self.state.velocity = velocity
        self.state.momentum = momentum
        self.state.direction = direction
        self.state.confidence = confidence
        self.state.sources_active = len(active_prices)
        self.state.last_update = now
        self.state.reference_price = self._reference_price

        # Fire callbacks
        if self._on_state_change:
            await self._on_state_change(self.state)

        if direction != old_direction and old_direction != 0 and self._on_direction_change:
            await self._on_direction_change(old_direction, direction, self.state)

    def get_price_change_pct(self, seconds: int = 10) -> float:
        """Get price change percentage over last N seconds."""
        if len(self._tick_buffer) < 2:
            return 0.0

        now = time.time()
        current = self._tick_buffer[-1].price

        # Find tick from N seconds ago
        for tick in reversed(self._tick_buffer):
            if now - tick.timestamp >= seconds:
                if tick.price > 0:
                    return (current - tick.price) / tick.price
                break

        return 0.0

    def get_ema_crossover(self) -> float:
        """Get EMA fast - slow difference. Positive = bullish."""
        return self._ema_fast - self._ema_slow

    def get_recent_ticks(self, count: int = 60) -> List[PriceTick]:
        """Get last N ticks for analysis."""
        return list(self._tick_buffer)[-count:]
