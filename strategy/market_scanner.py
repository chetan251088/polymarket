"""
Market scanner - finds and tracks active BTC Up/Down 5-minute markets on Polymarket.
Time-window aware: tracks which 5-min period is currently tradeable,
manages transitions between windows, and provides reference prices.
"""

import asyncio
import time
import re
from datetime import datetime, timezone
from typing import Callable, Dict, List, Optional
from dataclasses import dataclass, field
from api.gamma_client import GammaApiClient
from config.settings import StrategyConfig, Settings
from utils.logger import get_logger

log = get_logger("scanner")

# 5 minutes in seconds
WINDOW_DURATION = 300


@dataclass
class TrackedMarket:
    """A BTC Up/Down market being tracked with window metadata."""
    market_id: str
    event_id: str
    event_title: str
    event_slug: str
    question: str
    condition_id: str
    up_token_id: str       # Token ID for "Up" outcome
    down_token_id: str     # Token ID for "Down" outcome
    up_price: float = 0.5
    down_price: float = 0.5
    volume_24h: float = 0.0
    liquidity: float = 0.0
    end_date: str = ""
    start_date: str = ""
    last_updated: float = 0.0
    is_active: bool = True
    neg_risk: bool = False
    # Window timing
    window_start_ts: float = 0.0  # Unix timestamp of window start
    window_end_ts: float = 0.0    # Unix timestamp of window end
    reference_btc_price: float = 0.0  # BTC price at window start (Chainlink)

    @property
    def has_started(self) -> bool:
        """Has this market window started?"""
        if self.window_start_ts <= 0:
            return True
        return time.time() >= self.window_start_ts

    @property
    def seconds_remaining(self) -> float:
        """Seconds until this window closes."""
        if self.window_end_ts <= 0:
            return float("inf")
        return max(0, self.window_end_ts - time.time())

    @property
    def seconds_elapsed(self) -> float:
        """Seconds since this window opened."""
        if self.window_start_ts <= 0:
            return 0.0
        return max(0, time.time() - self.window_start_ts)

    @property
    def is_tradeable(self) -> bool:
        """Can we still enter a position in this window?"""
        return (
            self.is_active
            and self.has_started
            and self.seconds_remaining > 60  # Exit buffer
        )

    @property
    def is_expiring(self) -> bool:
        """Is this window about to close (within 60s)?"""
        return 0 < self.seconds_remaining <= 60

    @property
    def is_expired(self) -> bool:
        """Has this window closed?"""
        return self.window_end_ts > 0 and time.time() >= self.window_end_ts


class MarketScanner:
    """Scans Polymarket for active BTC Up/Down 5-minute markets.

    Time-window aware:
    - Tracks which 5-min window is currently active
    - Parses end_date to determine window boundaries
    - Manages transitions between consecutive windows
    - Provides the current tradeable market to the strategy
    """

    def __init__(self, gamma_client: GammaApiClient, config: StrategyConfig, settings: Settings):
        self._gamma = gamma_client
        self._config = config
        self._settings = settings
        self._manual_mode = settings.manual_market.enabled
        self._manual_market: Optional[TrackedMarket] = None
        self._tracked_markets: Dict[str, TrackedMarket] = {}
        # Reference prices keyed by window start timestamp to prevent drift
        # when market IDs churn for the same 5-minute window.
        self._window_reference_prices: Dict[int, float] = {}
        self._scan_interval = config.scan_interval_seconds
        self._running = False
        self._current_market_id: Optional[str] = None
        self._on_window_change: Optional[Callable] = None
        self._on_new_market: Optional[Callable] = None

    @property
    def tracked_markets(self) -> Dict[str, TrackedMarket]:
        return self._tracked_markets

    def on_window_change(self, callback: Callable):
        """Callback when the active window transitions to a new market.
        Signature: callback(old_market: Optional[TrackedMarket], new_market: TrackedMarket)
        """
        self._on_window_change = callback

    def on_new_market(self, callback: Callable):
        """Callback when a new market is discovered.
        Signature: callback(market: TrackedMarket)
        """
        self._on_new_market = callback

    def get_current_market(self) -> Optional[TrackedMarket]:
        """Get the currently active, tradeable market window."""
        if self._current_market_id and self._current_market_id in self._tracked_markets:
            market = self._tracked_markets[self._current_market_id]
            if market.is_active and market.has_started and not market.is_expired:
                return market

        # Find the best active market if current is stale
        return self._find_best_active_market()

    def get_best_market(self) -> Optional[TrackedMarket]:
        """Get the best market to trade. Prefers the current window."""
        return self.get_current_market()

    def get_expiring_markets(self) -> List[TrackedMarket]:
        """Get markets that are about to expire (within 60s)."""
        return [
            m for m in self._tracked_markets.values()
            if m.is_active and m.is_expiring
        ]

    def get_next_market(self) -> Optional[TrackedMarket]:
        """Get the next upcoming market window (not yet active or just started)."""
        current = self.get_current_market()
        if not current:
            return None

        best_next = None
        for m in self._tracked_markets.values():
            if m.market_id == current.market_id:
                continue
            if m.is_active and not m.is_expired:
                if best_next is None or m.window_start_ts > current.window_start_ts:
                    best_next = m
        return best_next

    def _find_best_active_market(self) -> Optional[TrackedMarket]:
        """Find the best active market sorted by: tradeable > liquidity > soonest end."""
        candidates = [
            m for m in self._tracked_markets.values()
            if m.is_active and m.has_started and not m.is_expired and m.up_token_id and m.down_token_id
        ]
        if not candidates:
            return None

        # Prefer tradeable (>60s remaining) markets with highest liquidity
        tradeable = [m for m in candidates if m.is_tradeable]
        if tradeable:
            best = max(tradeable, key=lambda m: m.liquidity)
        else:
            # All expiring - pick the one expiring last
            best = max(candidates, key=lambda m: m.seconds_remaining)

        self._current_market_id = best.market_id
        return best

    def _parse_window_times(self, mkt_data: dict) -> tuple[float, float]:
        """Parse window start/end timestamps from market data.

        Tries multiple approaches:
        1. Parse end_date / start_date ISO strings
        2. Extract timestamp from event slug (btc-updown-5m-{timestamp})
        3. Estimate based on current time and 5-min boundaries
        """
        start_ts = 0.0
        end_ts = 0.0

        # First choice: exact 5m slug timestamp (btc-updown-5m-{unix_ts})
        slug = (mkt_data.get("event_slug", "") or "").lower()
        slug_match = re.search(r"btc-updown-5m-(\d{10,13})$", slug)
        if slug_match:
            ts = int(slug_match.group(1))
            if ts > 1e12:  # Milliseconds
                ts = ts / 1000
            start_ts = float(ts)
            end_ts = start_ts + WINDOW_DURATION

        # Try parsing ISO dates
        for date_field, target in [("end_date", "end"), ("start_date", "start")]:
            date_str = mkt_data.get(date_field, "")
            if date_str:
                try:
                    # Handle various ISO formats
                    dt = datetime.fromisoformat(date_str.replace("Z", "+00:00"))
                    ts = dt.timestamp()
                    if target == "end" and end_ts == 0.0:
                        end_ts = ts
                    elif target == "start" and start_ts == 0.0:
                        start_ts = ts
                except (ValueError, AttributeError):
                    pass

        # Fallback: generic slug timestamp extraction
        slug = mkt_data.get("event_slug", "")
        match = re.search(r"5m[_-](\d{10,13})", slug)
        if match:
            ts = int(match.group(1))
            if ts > 1e12:  # Milliseconds
                ts = ts / 1000
            # Slug timestamp could be start or end - use as start
            if start_ts == 0.0:
                start_ts = ts
            if end_ts == 0.0:
                end_ts = ts + WINDOW_DURATION

        # If we have end but not start, derive start
        if end_ts > 0 and start_ts == 0:
            start_ts = end_ts - WINDOW_DURATION

        # If we have start but not end, derive end
        if start_ts > 0 and end_ts == 0:
            end_ts = start_ts + WINDOW_DURATION

        # If we have nothing, estimate based on 5-min boundaries
        if start_ts == 0 and end_ts == 0:
            now = time.time()
            # Round down to nearest 5-min boundary
            start_ts = now - (now % WINDOW_DURATION)
            end_ts = start_ts + WINDOW_DURATION

        return start_ts, end_ts

    @staticmethod
    def _window_key(window_start_ts: float) -> int:
        """Normalize a window start timestamp into an integer cache key."""
        if window_start_ts <= 0:
            return 0
        return int(round(window_start_ts))

    def _create_manual_market(self) -> TrackedMarket:
        """Create TrackedMarket from manual configuration."""
        cfg = self._settings.manual_market

        return TrackedMarket(
            market_id=cfg.market_id,
            event_id=cfg.market_id,  # Use same as market_id
            event_title=cfg.question,
            event_slug=cfg.market_slug,
            question=cfg.question,
            condition_id=cfg.market_id,  # Use same as market_id
            up_token_id=cfg.up_token_id,
            down_token_id=cfg.down_token_id,
            up_price=0.5,  # Will be updated via WebSocket
            down_price=0.5,
            volume_24h=0.0,
            liquidity=0.0,
            end_date="",
            start_date="",
            last_updated=time.time(),
            is_active=True,
            neg_risk=False,
            window_start_ts=float(cfg.start_timestamp) if cfg.start_timestamp > 0 else time.time(),
            window_end_ts=float(cfg.end_timestamp) if cfg.end_timestamp > 0 else time.time() + WINDOW_DURATION,
            reference_btc_price=cfg.reference_price,
        )

    async def scan_once(self) -> List[TrackedMarket]:
        """Perform a single scan for BTC 5-min markets or use manual config."""

        # Manual mode: return pre-configured market
        if self._manual_mode:
            if self._manual_market is None:
                self._manual_market = self._create_manual_market()
                self._tracked_markets[self._manual_market.market_id] = self._manual_market
                self._current_market_id = self._manual_market.market_id
                log.info("manual_market_configured",
                        market_id=self._manual_market.market_id[:16] if len(self._manual_market.market_id) > 16 else self._manual_market.market_id,
                        up_token=self._manual_market.up_token_id[:8] if len(self._manual_market.up_token_id) > 8 else self._manual_market.up_token_id,
                        down_token=self._manual_market.down_token_id[:8] if len(self._manual_market.down_token_id) > 8 else self._manual_market.down_token_id,
                        question=self._manual_market.question)
                if self._on_new_market:
                    await self._on_new_market(self._manual_market)
            return [self._manual_market]

        # Normal mode: query Gamma API
        try:
            btc_markets = await self._gamma.find_btc_5min_markets()
            now_ts = time.time()

            new_markets = []
            seen_ids = set()

            for mkt in btc_markets:
                market_id = mkt["market_id"]

                # Parse window timing
                start_ts, end_ts = self._parse_window_times(mkt)
                # Keep only currently relevant windows:
                # - not already ended
                # - current window or immediate next one
                if end_ts <= now_ts:
                    continue
                if start_ts > now_ts + WINDOW_DURATION:
                    continue

                seen_ids.add(market_id)

                # Check if market already exists to preserve reference_btc_price
                existing = self._tracked_markets.get(market_id)
                existing_ref_price = existing.reference_btc_price if existing else 0.0
                window_key = self._window_key(start_ts)
                if existing_ref_price <= 0 and window_key > 0:
                    existing_ref_price = self._window_reference_prices.get(window_key, 0.0)
                if existing_ref_price > 0 and window_key > 0:
                    self._window_reference_prices[window_key] = existing_ref_price

                tracked = TrackedMarket(
                    market_id=market_id,
                    event_id=mkt.get("event_id", ""),
                    event_title=mkt.get("event_title", ""),
                    event_slug=mkt.get("event_slug", ""),
                    question=mkt.get("question", ""),
                    condition_id=mkt.get("condition_id", ""),
                    up_token_id=mkt.get("up_token_id", ""),
                    down_token_id=mkt.get("down_token_id", ""),
                    up_price=mkt.get("up_price", 0.5),
                    down_price=mkt.get("down_price", 0.5),
                    volume_24h=mkt.get("volume_24h", 0),
                    liquidity=mkt.get("liquidity", 0),
                    end_date=mkt.get("end_date", ""),
                    start_date=mkt.get("start_date", ""),
                    last_updated=time.time(),
                    is_active=True,
                    neg_risk=bool(mkt.get("neg_risk")),
                    window_start_ts=start_ts,
                    window_end_ts=end_ts,
                    reference_btc_price=existing_ref_price,  # Preserve existing reference price
                )

                is_new = market_id not in self._tracked_markets
                self._tracked_markets[market_id] = tracked
                if tracked.reference_btc_price > 0 and window_key > 0:
                    self._window_reference_prices[window_key] = tracked.reference_btc_price

                if is_new:
                    new_markets.append(tracked)
                    if tracked.is_tradeable:
                        log.info(
                            "new_5min_market",
                            market_id=market_id[:16],
                            title=tracked.event_title[:60],
                            remaining=f"{tracked.seconds_remaining:.0f}s",
                            liquidity=tracked.liquidity,
                        )
                    # Only subscribe callback for currently live/tradeable windows.
                    if self._on_new_market and tracked.is_tradeable:
                        await self._on_new_market(tracked)

            # Mark unseen markets as inactive
            for mid in list(self._tracked_markets.keys()):
                if mid not in seen_ids:
                    self._tracked_markets[mid].is_active = False

            # Clean up expired markets (keep last 10 for history)
            expired = [
                mid for mid, m in self._tracked_markets.items()
                if m.is_expired and not m.is_active
            ]
            if len(expired) > 10:
                for mid in expired[:-10]:
                    del self._tracked_markets[mid]

            # Prune stale cached window references (older than 1 hour).
            stale_before = int(now_ts - 3600)
            for wkey in list(self._window_reference_prices.keys()):
                if wkey < stale_before:
                    del self._window_reference_prices[wkey]

            # Check for window transition
            await self._check_window_transition()

            active_count = len([m for m in self._tracked_markets.values() if m.is_active])
            log.info(
                "scan_complete",
                total=len(self._tracked_markets),
                active=active_count,
                new=len(new_markets),
                current=self._current_market_id[:16] if self._current_market_id else "none",
            )
            return new_markets

        except Exception as e:
            log.error("scan_failed", error=str(e))
            return []

    async def _check_window_transition(self):
        """Check if we need to transition to a new market window."""
        current = self.get_current_market()
        if current is None:
            # No current market - try to find one
            new_best = self._find_best_active_market()
            if new_best and self._on_window_change:
                await self._on_window_change(None, new_best)
            return

        # If current is expired or about to expire, look for next window
        if current.is_expired:
            old_id = self._current_market_id
            self._current_market_id = None
            new_best = self._find_best_active_market()

            if new_best:
                log.info(
                    "window_transition",
                    old=old_id[:16] if old_id else "none",
                    new=new_best.market_id[:16],
                    remaining=f"{new_best.seconds_remaining:.0f}s",
                )
                if self._on_window_change:
                    old_market = self._tracked_markets.get(old_id) if old_id else None
                    await self._on_window_change(old_market, new_best)

    async def run(self):
        """Continuously scan for markets."""
        self._running = True
        log.info("scanner_started", interval=self._scan_interval)
        while self._running:
            await self.scan_once()
            await asyncio.sleep(self._scan_interval)

    async def stop(self):
        self._running = False

    def update_market_price(self, market_id: str, up_price: float, down_price: float):
        """Update market prices from WebSocket data."""
        if market_id in self._tracked_markets:
            self._tracked_markets[market_id].up_price = up_price
            self._tracked_markets[market_id].down_price = down_price
            self._tracked_markets[market_id].last_updated = time.time()

    def update_market_price_by_token(self, token_id: str, price: float):
        """Update market price for a specific token (from CLOB WS)."""
        for market in self._tracked_markets.values():
            if market.up_token_id == token_id:
                market.up_price = price
                market.down_price = max(0, 1.0 - price)
                market.last_updated = time.time()
                return
            if market.down_token_id == token_id:
                market.down_price = price
                market.up_price = max(0, 1.0 - price)
                market.last_updated = time.time()
                return

    def set_reference_price(
        self,
        market_id: str,
        btc_price: float,
        overwrite: bool = False,
        reason: str = "",
    ):
        """Set the Chainlink BTC reference price at window start."""
        if market_id in self._tracked_markets:
            market = self._tracked_markets[market_id]
            window_key = self._window_key(market.window_start_ts)
            cached_ref = self._window_reference_prices.get(window_key, 0.0) if window_key > 0 else 0.0

            if overwrite and btc_price > 0:
                market.reference_btc_price = btc_price
                if window_key > 0:
                    self._window_reference_prices[window_key] = btc_price
                log.info(
                    "reference_price_set",
                    market=market_id[:16],
                    btc_price=f"${btc_price:,.2f}",
                    overwrite=True,
                    reason=reason or "overwrite",
                )
            # Window-level lock: if already known for this 5-minute window, reuse it.
            elif cached_ref > 0:
                if market.reference_btc_price == 0.0:
                    market.reference_btc_price = cached_ref
                    log.info(
                        "reference_price_set",
                        market=market_id[:16],
                        btc_price=f"${cached_ref:,.2f}",
                    )
                if btc_price > 0 and abs(btc_price - cached_ref) > 0.01:
                    log.debug(
                        "reference_price_window_locked",
                        market=market_id[:16],
                        locked_ref=f"${cached_ref:,.2f}",
                        attempted_new=f"${btc_price:,.2f}",
                    )
            # Only set fresh reference if neither market nor window has one.
            elif market.reference_btc_price == 0.0:
                market.reference_btc_price = btc_price
                if window_key > 0:
                    self._window_reference_prices[window_key] = btc_price
                log.info(
                    "reference_price_set",
                    market=market_id[:16],
                    btc_price=f"${btc_price:,.2f}",
                )
            else:
                # Reference price already set for this window, don't update it
                log.debug(
                    "reference_price_already_set",
                    market=market_id[:16],
                    current_ref=f"${market.reference_btc_price:,.2f}",
                    attempted_new=f"${btc_price:,.2f}",
                )

            # Keep all tracked markets in the same 5-minute window aligned.
            effective_ref = self._window_reference_prices.get(window_key, market.reference_btc_price)
            if effective_ref > 0 and window_key > 0:
                for tracked in self._tracked_markets.values():
                    if self._window_key(tracked.window_start_ts) != window_key:
                        continue
                    if tracked.reference_btc_price == 0.0 or overwrite:
                        tracked.reference_btc_price = effective_ref
