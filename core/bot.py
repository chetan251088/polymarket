"""
Main Bot Orchestrator.
Wires all components together and runs the trading loop.
Single asyncio event loop for maximum speed.
"""

import asyncio
import signal
import time
from collections import deque
from datetime import datetime
from typing import Optional, Any
import orjson

from config.settings import Settings, get_settings
from api.auth import PolymarketAuth
from api.clob_client import ClobApiClient
from api.event_page_client import PolymarketEventPageClient
from api.gamma_client import GammaApiClient
from api.websocket_handler import PolymarketWebSocket
from feeds.binance_feed import BinanceFeed
from feeds.coinbase_feed import CoinbaseFeed
from feeds.bybit_feed import BybitFeed
from feeds.chainlink_feed import ChainlinkFeed
from feeds.price_aggregator import PriceAggregator, AggregatedState
from strategy.market_scanner import MarketScanner
from strategy.strategies.btc_scalp import BtcScalpStrategy, SignalType
from ai.strategy_integrator import AIOptimizedBtcScalpStrategy
from risk.risk_manager import RiskManager
from execution.order_manager import OrderManager
from data.database import Database
from utils.logger import setup_logging, get_logger, get_event_queue
from utils.alerts import AlertManager

log = get_logger("bot")


class TradingBot:
    """Main trading bot orchestrator."""
    _CHAINLINK_HISTORY_MAX_SAMPLES = 1200
    _REFERENCE_ANCHOR_MAX_DRIFT_SECONDS = 2.0
    _REFERENCE_ALLOW_LIVE_FALLBACK = False
    _REFERENCE_FALLBACK_MAX_ELAPSED_SECONDS = 2.0
    _REFERENCE_CORRECTION_MAX_ELAPSED_SECONDS = 240.0
    _REFERENCE_CORRECTION_MIN_DELTA_USD = 0.5
    _REFERENCE_PENDING_LOG_COOLDOWN_SECONDS = 10.0

    def __init__(self, settings: Optional[Settings] = None):
        self._settings = settings or get_settings()
        self._running = False
        # Support multiple positions: one per market window (max 2 during transitions)
        self._active_positions: dict[str, str] = {}  # market_id -> position_id
        self._resolved_market_ids: set[str] = set()

        # Components - initialized in start()
        self._auth: Optional[PolymarketAuth] = None
        self._clob: Optional[ClobApiClient] = None
        self._gamma: Optional[GammaApiClient] = None
        self._pm_ws: Optional[PolymarketWebSocket] = None
        self._binance: Optional[BinanceFeed] = None
        self._coinbase: Optional[CoinbaseFeed] = None
        self._bybit: Optional[BybitFeed] = None
        self._chainlink: Optional[ChainlinkFeed] = None
        self._aggregator: Optional[PriceAggregator] = None
        self._scanner: Optional[MarketScanner] = None
        self._strategy: Optional[AIOptimizedBtcScalpStrategy] = None
        self._risk: Optional[RiskManager] = None
        self._executor: Optional[OrderManager] = None
        self._db: Optional[Database] = None
        self._alerts: Optional[AlertManager] = None
        self._dashboard_server: Optional[Any] = None
        self._stopping: bool = False
        self._stopped_event = asyncio.Event()
        self._stopped_event.set()
        self._chainlink_history: deque[tuple[float, float]] = deque(maxlen=self._CHAINLINK_HISTORY_MAX_SAMPLES)
        self._reference_pending_log_time: dict[str, float] = {}
        self._reference_anchor_meta: dict[str, dict[str, Any]] = {}
        self._event_page_client: Optional[PolymarketEventPageClient] = None
        self._web_reference_tasks: dict[str, asyncio.Task] = {}
        self._web_reference_attempt_time: dict[str, float] = {}
        self._web_reference_fail_log_time: dict[str, float] = {}

        self._web_reference_enabled = bool(self._settings.scalp.web_reference_enabled)
        self._web_reference_verify_only = bool(self._settings.scalp.web_reference_verify_only)
        self._web_reference_timeout_seconds = max(2.0, float(self._settings.scalp.web_reference_timeout_seconds))
        self._web_reference_retry_interval_seconds = max(
            5.0,
            float(self._settings.scalp.web_reference_retry_interval_seconds),
        )
        self._web_reference_max_elapsed_seconds = max(
            1.0,
            float(self._settings.scalp.web_reference_max_elapsed_seconds),
        )
        self._web_reference_min_correction_delta_usd = max(
            0.0,
            float(self._settings.scalp.web_reference_min_correction_delta_usd),
        )
        self._web_reference_max_live_gap_usd = max(
            0.0,
            float(self._settings.scalp.web_reference_max_live_gap_usd),
        )
        self._web_reference_source_of_truth_only = bool(
            self._settings.scalp.web_reference_source_of_truth_only
        )

    async def start(self):
        """Initialize all components and start the bot."""
        self._stopping = False
        self._stopped_event.clear()
        setup_logging(self._settings.log_level)
        s = self._settings

        # Log startup mode
        if s.manual_market.enabled:
            log.info(
                "bot_starting_manual_mode",
                market_id=s.manual_market.market_id,
                question=s.manual_market.question,
                dry_run=s.dry_run,
            )
        else:
            log.info(
                "bot_starting",
                dry_run=s.dry_run,
                mode="DRY_RUN" if s.dry_run else "LIVE",
            )

        # Initialize database
        self._db = Database(s.db_path)
        await self._db.initialize()

        # Initialize alerts
        self._alerts = AlertManager(
            bot_token=s.alerts.telegram_bot_token,
            chat_id=s.alerts.telegram_chat_id,
            enabled=s.alerts.enabled,
        )
        await self._alerts.initialize()

        # Initialize auth
        self._auth = PolymarketAuth(s.polymarket)
        auth_ok = await self._auth.initialize()
        if not auth_ok and not s.dry_run:
            log.error("auth_required_for_live_trading")
            return

        # Initialize API clients
        self._clob = ClobApiClient(self._auth, s)
        self._gamma = GammaApiClient(s.polymarket)
        if self._web_reference_enabled:
            self._event_page_client = PolymarketEventPageClient(
                timeout_seconds=self._web_reference_timeout_seconds,
                max_retries=2,
                browser_fallback_enabled=self._settings.scalp.web_reference_browser_fallback_enabled,
                browser_timeout_seconds=self._settings.scalp.web_reference_browser_timeout_seconds,
                browser_path=self._settings.scalp.web_reference_browser_path,
            )
            log.info(
                "web_reference_client_ready",
                browser_fallback_enabled=self._settings.scalp.web_reference_browser_fallback_enabled,
                browser_path=(
                    self._event_page_client._browser_path if self._event_page_client else ""
                ),
                timeout_seconds=self._web_reference_timeout_seconds,
            )

        # Initialize risk manager
        self._risk = RiskManager(
            s.risk,
            is_dry_run_provider=lambda: self._settings.dry_run,
        )

        # Initialize order executor
        self._executor = OrderManager(
            clob_client=self._clob,
            risk_manager=self._risk,
            alerts=self._alerts,
            scalp_config=s.scalp,
            dry_run=s.dry_run,
        )

        # Initialize price aggregator
        self._aggregator = PriceAggregator(
            buffer_size=s.scalp.tick_buffer_size,
            ema_fast_seconds=s.scalp.ema_fast_seconds,
            ema_slow_seconds=s.scalp.ema_slow_seconds,
        )
        self._aggregator.on_state_change(self._on_price_state_change)

        # Initialize BTC price feeds
        self._binance = BinanceFeed()
        self._coinbase = CoinbaseFeed()
        self._bybit = BybitFeed()
        self._chainlink = ChainlinkFeed()

        # Wire feeds to aggregator
        self._binance.on_tick(self._aggregator.on_tick)
        self._coinbase.on_tick(self._aggregator.on_tick)
        self._bybit.on_tick(self._aggregator.on_tick)
        self._chainlink.on_tick(self._aggregator.on_tick)

        # Initialize market scanner (with manual mode support)
        self._scanner = MarketScanner(self._gamma, s.strategy, s)

        # Initialize AI-optimized strategy
        self._strategy = AIOptimizedBtcScalpStrategy(s.scalp, s.risk, s.news)

        # Initialize Polymarket WebSocket
        self._pm_ws = PolymarketWebSocket(s.polymarket)
        # Wire WebSocket callbacks
        self._pm_ws.on_price_change(self._on_polymarket_price_change)
        self._pm_ws.on_book_update(self._on_polymarket_book_update)
        self._pm_ws.on_trade(self._on_polymarket_trade)
        self._pm_ws.on_rtds_chainlink_price(self._on_chainlink_price_update)

        # Wire scanner callbacks for WebSocket subscription management
        self._scanner.on_new_market(self._on_new_market_discovered)
        self._scanner.on_window_change(self._on_window_transition)

        # Alert bot started
        self._alerts.bot_started(s.dry_run)

        # Start all tasks
        self._running = True
        log.info("bot_started", components="all_initialized")

        try:
            await asyncio.gather(
                self._binance.connect(),
                self._coinbase.connect(),
                self._bybit.connect(),
                self._chainlink.connect(),
                self._scanner.run(),
                self._pm_ws.connect(),  # Start Polymarket WebSocket
                self._run_dashboard(),
                return_exceptions=True,
            )
        except asyncio.CancelledError:
            log.info("bot_cancelled")
        finally:
            await self.stop()

    async def _on_price_state_change(self, state: AggregatedState):
        """Called on every aggregated BTC price update.
        This is the HOT PATH - must be fast.
        Supports multiple positions (one per market window).
        """
        if not self._running:
            return
        self._resolve_expired_markets(state.median_price)

        # Get best market to trade
        market = self._scanner.get_best_market()
        if market is None:
            return
        self._schedule_web_reference_fetch(market, live_price=state.median_price, force=False)

        # Check for positions to exit (iterate over all active positions)
        for market_id, position_id in list(self._active_positions.items()):
            pos = self._risk.get_position(position_id)
            if not pos:
                # Position was closed externally
                del self._active_positions[market_id]
                continue

            # Update position price based on current market odds
            # (Note: position might be in an expiring market different from current best)
            pos_market = self._scanner.tracked_markets.get(pos.market_id)
            if pos_market:
                if pos.side == "UP":
                    pos.update_price(pos_market.up_price)
                else:
                    pos.update_price(pos_market.down_price)

                # Check exit conditions for this position
                signal = self._strategy.evaluate(
                    state=state,
                    market=pos_market,
                    has_position=True,
                    position_pnl_pct=pos.pnl_pct,
                    position_age_seconds=pos.age_seconds,
                    position_side=pos.side,
                )

                if signal.signal_type == SignalType.EXIT:
                    pnl = await self._executor.execute_exit(
                        position_id,
                        reason=signal.reason,
                    )

                    # Record trade in database
                    await self._db.record_trade(
                        trade_id=position_id,
                        market_id=pos.market_id,
                        token_id=pos.token_id,
                        side=pos.side,
                        entry_price=pos.entry_price,
                        exit_price=pos.current_price,
                        size_usd=pos.size_usd,
                        size_shares=pos.size_shares,
                        pnl=pnl,
                        entry_time=pos.entry_time,
                        exit_time=time.time(),
                        exit_reason=signal.reason,
                        btc_entry_price=signal.btc_price,
                        btc_exit_price=state.median_price,
                    )

                    del self._active_positions[market_id]
                    self._strategy.on_position_closed(pos.market_id, signal.reason)
                    self._strategy.reset_position()

                    # Push event to dashboard
                    try:
                        queue = get_event_queue()
                        queue.put_nowait({
                            "type": "trade_closed",
                            "pnl": pnl,
                            "reason": signal.reason,
                        })
                    except asyncio.QueueFull:
                        pass

        # Check for entry opportunity in current market
        # Only enter if we don't already have a position in this market
        has_position_in_market = market.market_id in self._active_positions
        if not has_position_in_market:
            signal = self._strategy.evaluate(
                state=state,
                market=market,
                has_position=False,
                position_pnl_pct=0.0,
                position_age_seconds=0.0,
            )

            if signal.signal_type in (SignalType.BUY_UP, SignalType.BUY_DOWN):
                # Enforce max 2 concurrent positions (current + next window)
                if len(self._active_positions) >= 2:
                    log.debug("skip_entry_max_positions", count=len(self._active_positions))
                    return

                position_id = await self._executor.execute_entry(signal)
                if position_id:
                    self._active_positions[market.market_id] = position_id
                    self._strategy.on_position_opened(market.market_id)

                    # Push event to dashboard
                    try:
                        queue = get_event_queue()
                        queue.put_nowait({
                            "type": "trade_opened",
                            "position_id": position_id,
                            "side": "UP" if signal.signal_type == SignalType.BUY_UP else "DOWN",
                            "price": signal.price,
                            "btc_price": signal.btc_price,
                            "confidence": signal.confidence,
                        })
                    except asyncio.QueueFull:
                        pass

    async def _on_polymarket_price_change(self, event: dict):
        """Handle Polymarket CLOB price change events (best bid/ask moved).

        Updates the tracked market prices in the scanner so the strategy
        sees real-time Polymarket odds instead of stale polling data.
        """
        token_id = event.get("asset_id") or event.get("asset", "")
        if not token_id:
            return

        best_bid = 0.0
        best_ask = 0.0

        # best_bid_ask events may include direct best prices.
        try:
            best_bid = float(event.get("best_bid", 0) or 0)
        except (ValueError, TypeError):
            best_bid = 0.0
        try:
            best_ask = float(event.get("best_ask", 0) or 0)
        except (ValueError, TypeError):
            best_ask = 0.0

        # New schema: price_changes. Legacy schema: changes.
        changes = event.get("price_changes") or event.get("changes") or []
        if isinstance(changes, list):
            for change in changes:
                try:
                    p = float(change.get("price", 0))
                    if p <= 0:
                        continue
                    side = str(change.get("side", "")).upper()
                    # BUY levels are bids, SELL levels are asks.
                    if side == "BUY":
                        best_bid = max(best_bid, p)
                    elif side == "SELL":
                        best_ask = p if best_ask == 0 or p < best_ask else best_ask
                    else:
                        if best_bid == 0:
                            best_bid = p
                        if best_ask == 0:
                            best_ask = p
                except (ValueError, TypeError, AttributeError):
                    continue

        if best_bid <= 0 and best_ask <= 0:
            return

        # Mark positions conservatively on executable side (best bid).
        # Fallback to mid only when bid is unavailable.
        if best_bid > 0:
            price = best_bid
        elif best_ask > 0:
            price = best_ask
        else:
            return

        if price > 0:
            self._scanner.update_market_price_by_token(token_id, price)

    async def _on_polymarket_book_update(self, event: dict):
        """Handle full orderbook snapshot from CLOB WS.

        Could be used for depth analysis, slippage calculation, etc.
        For now, just log significant orderbook state.
        """
        token_id = event.get("asset_id") or event.get("asset", "")
        buys = event.get("buys") or event.get("bids") or []
        sells = event.get("sells") or event.get("asks") or []

        # Calculate total depth at top 5 levels
        buy_depth = sum(float(b.get("size", 0)) for b in buys[:5])
        sell_depth = sum(float(s.get("size", 0)) for s in sells[:5])

        if buy_depth > 0 or sell_depth > 0:
            log.debug(
                "orderbook_snapshot",
                token=token_id[:16],
                buy_depth=f"${buy_depth:.0f}",
                sell_depth=f"${sell_depth:.0f}",
            )

    async def _on_polymarket_trade(self, event: dict):
        """Handle last trade price event from CLOB WS.

        Updates position mark-to-market if we have an active position.
        """
        token_id = event.get("asset_id", "")
        price = float(event.get("price", 0))

        if price > 0:
            self._scanner.update_market_price_by_token(token_id, price)

            # If we have active positions in this token, update mark price
            for position_id in self._active_positions.values():
                pos = self._risk.get_position(position_id)
                if pos and pos.token_id == token_id:
                    pos.update_price(price)

    @staticmethod
    def _parse_timestamp_seconds(raw_ts: Any, fallback: float = 0.0) -> float:
        """Parse timestamp into epoch seconds."""
        if isinstance(raw_ts, str):
            try:
                ts = datetime.fromisoformat(raw_ts.replace("Z", "+00:00")).timestamp()
            except ValueError:
                ts = fallback or time.time()
        else:
            try:
                ts = float(raw_ts)
            except (TypeError, ValueError):
                ts = fallback or time.time()
        if ts > 1e12:
            ts /= 1000.0
        return float(ts)

    def _record_chainlink_sample(self, timestamp_s: float, price: float):
        """Record one Chainlink sample into in-memory history."""
        if price <= 0:
            return
        ts = float(timestamp_s or 0.0)
        if ts <= 0:
            return
        self._chainlink_history.append((ts, float(price)))

    def _record_chainlink_payload_rows(self, rows: Any):
        """Record historical rows from RTDS payload.data snapshots."""
        if not isinstance(rows, list):
            return
        for row in rows:
            if not isinstance(row, dict):
                continue
            price_raw = row.get("value") or row.get("price") or row.get("answer")
            if price_raw is None:
                continue
            try:
                price = float(price_raw)
            except (TypeError, ValueError):
                continue
            ts = self._parse_timestamp_seconds(row.get("timestamp"), fallback=0.0)
            if ts > 0:
                self._record_chainlink_sample(ts, price)

    def _lookup_reference_price(self, window_start_ts: float) -> tuple[float, float, float]:
        """Find best Chainlink sample for market window start."""
        start_ts = float(window_start_ts or 0.0)
        if start_ts <= 0 or not self._chainlink_history:
            return 0.0, 0.0, float("inf")

        best_after: Optional[tuple[float, float]] = None
        best_before: Optional[tuple[float, float]] = None

        for ts, price in self._chainlink_history:
            if ts >= start_ts:
                if best_after is None or ts < best_after[0]:
                    best_after = (ts, price)
            else:
                if best_before is None or ts > best_before[0]:
                    best_before = (ts, price)

        selected = best_after or best_before
        if selected is None:
            return 0.0, 0.0, float("inf")

        selected_ts, selected_price = selected
        drift_s = abs(selected_ts - start_ts)
        return float(selected_price), float(selected_ts), float(drift_s)

    @staticmethod
    def _market_event_slug(market: Any) -> str:
        # Prefer deterministic epoch route for BTC 5m windows:
        # https://polymarket.com/event/btc-updown-5m-{window_start_epoch}
        start_ts = int(float(getattr(market, "window_start_ts", 0) or 0))
        if start_ts > 0:
            return f"btc-updown-5m-{start_ts}"

        slug = str(getattr(market, "event_slug", "") or "").strip().lower()
        if slug.startswith("event/"):
            slug = slug[6:]
        if slug.startswith("/event/"):
            slug = slug[7:]
        if slug:
            return slug
        return ""

    def _schedule_web_reference_fetch(self, market: Any, live_price: float = 0.0, force: bool = False):
        if not self._web_reference_enabled or not market or not self._running:
            return
        if not self._event_page_client or not self._scanner:
            return

        market_id = str(getattr(market, "market_id", "") or "")
        if not market_id:
            return

        current_ref = float(getattr(market, "reference_btc_price", 0.0) or 0.0)
        elapsed = max(float(getattr(market, "seconds_elapsed", 0.0) or 0.0), 0.0)
        if (
            (not self._web_reference_source_of_truth_only or current_ref > 0)
            and elapsed > self._web_reference_max_elapsed_seconds
        ):
            return

        if not force and current_ref > 0:
            anchor_meta = self._reference_anchor_meta.get(market_id, {})
            if bool(anchor_meta.get("web_checked")):
                return

        existing_task = self._web_reference_tasks.get(market_id)
        if existing_task and not existing_task.done():
            return

        now = time.time()
        last_attempt = self._web_reference_attempt_time.get(market_id, 0.0)
        if not force and (now - last_attempt) < self._web_reference_retry_interval_seconds:
            return

        self._web_reference_attempt_time[market_id] = now
        task = asyncio.create_task(
            self._fetch_and_apply_web_reference(
                market_id=market_id,
                event_slug=self._market_event_slug(market),
                expected_epoch=int(float(getattr(market, "window_start_ts", 0) or 0)),
                live_price=float(live_price or 0.0),
            )
        )
        self._web_reference_tasks[market_id] = task
        task.add_done_callback(lambda t, mid=market_id: self._on_web_reference_task_done(mid, t))

    def _on_web_reference_task_done(self, market_id: str, task: asyncio.Task):
        self._web_reference_tasks.pop(market_id, None)
        try:
            task.result()
        except asyncio.CancelledError:
            return
        except Exception as e:
            now = time.time()
            last_log = self._web_reference_fail_log_time.get(market_id, 0.0)
            if (now - last_log) >= self._web_reference_retry_interval_seconds:
                self._web_reference_fail_log_time[market_id] = now
                log.warning(
                    "reference_price_web_fetch_failed",
                    market_id=market_id[:16],
                    error=str(e),
                )

    async def _fetch_and_apply_web_reference(
        self,
        market_id: str,
        event_slug: str,
        expected_epoch: int,
        live_price: float,
    ):
        if not self._web_reference_enabled or not self._event_page_client:
            return
        if not self._scanner or not event_slug:
            return

        result = await self._event_page_client.fetch_price_to_beat(
            event_slug_or_url=event_slug,
            expected_epoch=expected_epoch,
        )
        if not result.ok:
            # ── Chainlink fallback: use our own price history ──
            # The "price to beat" is just the Chainlink BTC/USD price at the
            # event's start time.  When scraping fails (Cloudflare blocks, SPA
            # doesn't render, etc.), use the Chainlink samples we already have.
            if self._web_reference_source_of_truth_only and expected_epoch > 0:
                ref_price, ref_ts, drift_s = self._lookup_reference_price(float(expected_epoch))
                if ref_price > 0 and drift_s <= 30.0:
                    scrape_err = result.error or "unknown"
                    # Synthesize a successful result from Chainlink history
                    result = type(result)(
                        ok=True,
                        price=ref_price,
                        source=f"chainlink_fallback:drift={drift_s:.1f}s",
                        url=result.url or "",
                        event_epoch=expected_epoch,
                    )
                    log.info(
                        "reference_price_chainlink_fallback",
                        market_id=market_id[:16],
                        price=f"${ref_price:,.2f}",
                        drift=f"{drift_s:.1f}s",
                        scrape_error=scrape_err,
                    )

        if not result.ok:
            now = time.time()
            last_log = self._web_reference_fail_log_time.get(market_id, 0.0)
            if (now - last_log) >= self._web_reference_retry_interval_seconds:
                self._web_reference_fail_log_time[market_id] = now
                log.warning(
                    "reference_price_web_pending",
                    market_id=market_id[:16],
                    reason=result.error or "fetch_failed",
                    event_slug=event_slug,
                )
            return

        market = self._scanner.tracked_markets.get(market_id)
        if not market:
            return

        current_ref = float(market.reference_btc_price or 0.0)
        elapsed = max(float(market.seconds_elapsed), 0.0)
        if (
            (not self._web_reference_source_of_truth_only or current_ref > 0)
            and elapsed > self._web_reference_max_elapsed_seconds
        ):
            return

        web_price = float(result.price or 0.0)
        if web_price <= 0:
            return

        # Safety check: ignore clearly stale/invalid values far from current live BTC.
        live = float(live_price or 0.0)
        if live <= 0:
            live = self._get_resolution_price()
        if live > 0 and self._web_reference_max_live_gap_usd > 0:
            live_gap = abs(web_price - live)
            if live_gap > self._web_reference_max_live_gap_usd:
                log.warning(
                    "reference_price_web_rejected_live_gap",
                    market_id=market_id[:16],
                    web=f"${web_price:,.2f}",
                    live=f"${live:,.2f}",
                    gap=f"${live_gap:,.2f}",
                    threshold=f"${self._web_reference_max_live_gap_usd:,.2f}",
                    source=result.source,
                )
                return

        anchor_meta = self._reference_anchor_meta.get(market_id, {})
        anchor_meta["web_checked"] = True
        anchor_meta["web_source"] = result.source
        anchor_meta["web_epoch"] = int(result.event_epoch or 0)
        self._reference_anchor_meta[market_id] = anchor_meta

        if current_ref <= 0:
            self._scanner.set_reference_price(market_id, web_price, reason="web_scrape")
            if self._aggregator:
                self._aggregator.set_reference_price(web_price)
            anchor_meta["mode"] = "web_scrape"
            anchor_meta["price"] = web_price
            self._reference_pending_log_time.pop(market_id, None)
            log.warning(
                "reference_price_web_set",
                market_id=market_id[:16],
                btc_price=f"${web_price:,.2f}",
                source=result.source,
                remaining=f"{market.seconds_remaining:.0f}s",
            )
            return

        delta = abs(web_price - current_ref)
        if delta < self._web_reference_min_correction_delta_usd:
            return

        if self._web_reference_verify_only:
            log.warning(
                "reference_price_web_mismatch",
                market_id=market_id[:16],
                current=f"${current_ref:,.2f}",
                web=f"${web_price:,.2f}",
                delta=f"${web_price - current_ref:+.2f}",
                source=result.source,
            )
            return

        self._scanner.set_reference_price(
            market_id,
            web_price,
            overwrite=True,
            reason="web_scrape_override",
        )
        if self._aggregator:
            self._aggregator.set_reference_price(web_price)
        anchor_meta["mode"] = "web_scrape_override"
        anchor_meta["price"] = web_price
        self._reference_pending_log_time.pop(market_id, None)
        log.warning(
            "reference_price_web_override",
            market_id=market_id[:16],
            old=f"${current_ref:,.2f}",
            new=f"${web_price:,.2f}",
            delta=f"${web_price - current_ref:+.2f}",
            source=result.source,
            remaining=f"{market.seconds_remaining:.0f}s",
        )

    def _anchor_reference_for_market(self, market: Any, live_price: float = 0.0) -> bool:
        """Anchor market reference to start-of-window Chainlink price."""
        if not market:
            return False
        if not self._scanner or not self._aggregator:
            return False

        market_id = str(market.market_id)
        current_ref = float(market.reference_btc_price or 0.0)
        elapsed = max(float(market.seconds_elapsed), 0.0)

        # Strict mode: price-to-beat must come from web scrape only.
        # Chainlink anchoring and live fallback are disabled in this mode.
        if self._web_reference_source_of_truth_only:
            if current_ref <= 0:
                now = time.time()
                last_log = self._reference_pending_log_time.get(market_id, 0.0)
                if (now - last_log) >= self._REFERENCE_PENDING_LOG_COOLDOWN_SECONDS:
                    self._reference_pending_log_time[market_id] = now
                    log.warning(
                        "reference_price_pending_scrape_required",
                        market_id=market_id[:16],
                        elapsed=f"{elapsed:.0f}s",
                        remaining=f"{market.seconds_remaining:.0f}s",
                    )
            self._schedule_web_reference_fetch(market, live_price=live_price, force=False)
            return False

        reference_price, source_ts, drift_s = self._lookup_reference_price(market.window_start_ts)
        if reference_price > 0 and drift_s <= self._REFERENCE_ANCHOR_MAX_DRIFT_SECONDS:
            anchor_meta = self._reference_anchor_meta.get(market_id, {})
            current_drift = float(anchor_meta.get("drift_s", float("inf")))

            if current_ref <= 0:
                self._scanner.set_reference_price(market_id, reference_price, reason="anchored")
                self._aggregator.set_reference_price(reference_price)
                self._reference_anchor_meta[market_id] = {
                    "drift_s": drift_s,
                    "source_ts": source_ts,
                    "mode": "anchored",
                    "price": reference_price,
                }
                self._reference_pending_log_time.pop(market_id, None)
                log.info(
                    "reference_price_anchored",
                    market_id=market_id[:16],
                    btc_price=f"${reference_price:,.2f}",
                    drift=f"{drift_s:.2f}s",
                    source_ts=source_ts,
                    remaining=f"{market.seconds_remaining:.0f}s",
                )
                self._schedule_web_reference_fetch(market, live_price=live_price, force=False)
                return True

            price_delta = abs(reference_price - current_ref)
            correction_window_open = elapsed <= self._REFERENCE_CORRECTION_MAX_ELAPSED_SECONDS
            better_drift = drift_s + 0.25 < current_drift
            unknown_quality = current_drift == float("inf")
            should_correct = (
                correction_window_open
                and price_delta >= self._REFERENCE_CORRECTION_MIN_DELTA_USD
                and (better_drift or unknown_quality)
            )
            if should_correct:
                old_ref = current_ref
                self._scanner.set_reference_price(
                    market_id,
                    reference_price,
                    overwrite=True,
                    reason="anchored_correction",
                )
                self._aggregator.set_reference_price(reference_price)
                self._reference_anchor_meta[market_id] = {
                    "drift_s": drift_s,
                    "source_ts": source_ts,
                    "mode": "anchored_corrected",
                    "price": reference_price,
                }
                self._reference_pending_log_time.pop(market_id, None)
                log.warning(
                    "reference_price_corrected",
                    market_id=market_id[:16],
                    old=f"${old_ref:,.2f}",
                    new=f"${reference_price:,.2f}",
                    delta=f"${reference_price - old_ref:+.2f}",
                    drift=f"{drift_s:.2f}s",
                    remaining=f"{market.seconds_remaining:.0f}s",
                )
                self._schedule_web_reference_fetch(market, live_price=live_price, force=False)
                return True
            return False

        if (
            current_ref <= 0
            and self._REFERENCE_ALLOW_LIVE_FALLBACK
            and live_price > 0
            and elapsed <= self._REFERENCE_FALLBACK_MAX_ELAPSED_SECONDS
        ):
            fallback_price = float(live_price)
            self._scanner.set_reference_price(market_id, fallback_price, reason="live_fallback")
            self._aggregator.set_reference_price(fallback_price)
            self._reference_anchor_meta[market_id] = {
                "drift_s": float("inf"),
                "source_ts": 0.0,
                "mode": "live_fallback",
                "price": fallback_price,
            }
            self._reference_pending_log_time.pop(market_id, None)
            log.info(
                "reference_price_fallback_live",
                market_id=market_id[:16],
                btc_price=f"${fallback_price:,.2f}",
                elapsed=f"{elapsed:.1f}s",
            )
            return True

        if current_ref > 0:
            self._schedule_web_reference_fetch(market, live_price=live_price, force=False)
            return False

        now = time.time()
        last_log = self._reference_pending_log_time.get(market_id, 0.0)
        if (now - last_log) >= self._REFERENCE_PENDING_LOG_COOLDOWN_SECONDS:
            self._reference_pending_log_time[market_id] = now
            nearest = f"{drift_s:.2f}s" if reference_price > 0 else "n/a"
            log.warning(
                "reference_price_pending",
                market_id=market_id[:16],
                elapsed=f"{elapsed:.0f}s",
                remaining=f"{market.seconds_remaining:.0f}s",
                nearest_drift=nearest,
                history_samples=len(self._chainlink_history),
            )
        self._schedule_web_reference_fetch(market, live_price=live_price, force=False)
        return False

    async def _on_chainlink_price_update(self, event: dict):
        """Handle Chainlink BTC/USD oracle price from RTDS WS.

        This is the AUTHORITATIVE price for market resolution.
        Feed it into the price aggregator as the reference source.
        """
        payload = event.get("payload")
        if isinstance(payload, str):
            try:
                payload = orjson.loads(payload)
            except Exception:
                payload = {}
        if not isinstance(payload, dict):
            payload = {}

        payload_data = payload.get("data") if isinstance(payload, dict) else None
        self._record_chainlink_payload_rows(payload_data)
        latest_payload_row = {}
        if isinstance(payload_data, list) and payload_data:
            last = payload_data[-1]
            if isinstance(last, dict):
                latest_payload_row = last

        symbol = (
            event.get("symbol")
            or payload.get("symbol")
            or latest_payload_row.get("symbol")
            or payload.get("asset")
            or ""
        )
        price_raw = (
            event.get("price")
            or event.get("value")
            or payload.get("value")
            or payload.get("price")
            or payload.get("answer")
            or latest_payload_row.get("value")
            or latest_payload_row.get("price")
        )
        timestamp_raw = (
            event.get("timestamp")
            or payload.get("timestamp")
            or latest_payload_row.get("timestamp")
            or time.time()
        )

        symbol_normalized = str(symbol).replace("/", "").upper()
        if symbol_normalized and symbol_normalized != "BTCUSD":
            return

        if price_raw:
            try:
                price = float(price_raw)
            except (TypeError, ValueError):
                return

            timestamp = self._parse_timestamp_seconds(timestamp_raw, fallback=time.time())
            self._record_chainlink_sample(timestamp, price)

            # Feed to aggregator as "chainlink" source
            await self._aggregator.on_tick("chainlink", price, timestamp, 0.0)

            # Try to anchor window reference using timestamped chainlink history.
            market = self._scanner.get_current_market()
            if market:
                self._anchor_reference_for_market(market, live_price=price)

    async def _on_new_market_discovered(self, market):
        """Called when scanner discovers a new 5-min market.

        Subscribe to its token IDs on the CLOB WebSocket for real-time odds.
        """
        if market.up_token_id and market.down_token_id:
            await self._pm_ws.subscribe_markets([market.up_token_id, market.down_token_id])
            log.info(
                "subscribed_to_market",
                market_id=market.market_id[:16],
                up_token=market.up_token_id[:16],
                down_token=market.down_token_id[:16],
            )
            live_price = self._chainlink.chainlink_price if self._chainlink else 0.0
            if live_price <= 0 and self._aggregator:
                live_price = float(self._aggregator.state.median_price or 0.0)
            self._schedule_web_reference_fetch(market, live_price=live_price, force=False)

    async def _on_window_transition(self, old_market, new_market):
        """Called when the active trading window transitions to a new market.

        Re-subscribe WebSocket to the new market's tokens.
        """
        if new_market and new_market.up_token_id and new_market.down_token_id:
            # Resolve old window outcome for recent-history calibration.
            if old_market and old_market.market_id not in self._resolved_market_ids:
                final_price = self._get_resolution_price()
                if final_price > 0 and old_market.reference_btc_price > 0 and self._strategy:
                    self._strategy.on_market_resolved(
                        market_id=old_market.market_id,
                        reference_price=old_market.reference_btc_price,
                        final_price=final_price,
                        resolved_ts=time.time(),
                    )
                    self._resolved_market_ids.add(old_market.market_id)

            await self._pm_ws.subscribe_markets([new_market.up_token_id, new_market.down_token_id])
            if self._strategy:
                self._strategy.on_window_transition(new_market.market_id)
            log.info(
                "window_transitioned",
                old=old_market.market_id[:16] if old_market else "none",
                new=new_market.market_id[:16],
                remaining=f"{new_market.seconds_remaining:.0f}s",
            )

            # Anchor reference as soon as possible for the new window.
            live_price = self._chainlink.chainlink_price if self._chainlink else 0.0
            if live_price <= 0 and self._aggregator:
                live_price = float(self._aggregator.state.median_price or 0.0)
            self._anchor_reference_for_market(new_market, live_price=live_price)
            self._schedule_web_reference_fetch(new_market, live_price=live_price, force=True)

    def _get_resolution_price(self) -> float:
        """Best available BTC price for market resolution feedback."""
        chainlink_price = self._chainlink.chainlink_price if self._chainlink else 0.0
        if chainlink_price and chainlink_price > 0:
            return float(chainlink_price)
        agg_price = self._aggregator.state.median_price if self._aggregator else 0.0
        return float(agg_price or 0.0)

    def _resolve_expired_markets(self, fallback_btc_price: float):
        """Resolve recently expired windows for model calibration."""
        if not self._scanner or not self._strategy:
            return
        final_price = self._get_resolution_price() or float(fallback_btc_price or 0.0)
        if final_price <= 0:
            return

        for market in self._scanner.tracked_markets.values():
            if market.market_id in self._resolved_market_ids:
                continue
            if market.reference_btc_price <= 0:
                continue
            if not market.is_expired:
                continue
            self._strategy.on_market_resolved(
                market_id=market.market_id,
                reference_price=market.reference_btc_price,
                final_price=final_price,
                resolved_ts=time.time(),
            )
            self._resolved_market_ids.add(market.market_id)

    async def _run_dashboard(self):
        """Start the dashboard web server."""
        try:
            from dashboard.app import create_app
            import uvicorn

            app = create_app(self)
            config = uvicorn.Config(
                app,
                host=self._settings.dashboard.host,
                port=self._settings.dashboard.port,
                log_level="warning",
            )
            server = uvicorn.Server(config)
            self._dashboard_server = server
            await server.serve()
        except ImportError:
            log.warning("dashboard_not_available", msg="Install fastapi and uvicorn")
        except Exception as e:
            log.error("dashboard_error", error=str(e))
        finally:
            self._dashboard_server = None

    async def stop(self):
        """Graceful shutdown."""
        if self._stopping:
            await self._stopped_event.wait()
            return

        self._stopping = True
        self._stopped_event.clear()
        try:
            log.info("bot_stopping")
            self._running = False

            async def _run_shutdown_step(name: str, coro, timeout_s: float = 8.0):
                try:
                    await asyncio.wait_for(coro, timeout=timeout_s)
                except asyncio.TimeoutError:
                    log.warning("shutdown_timeout", component=name, timeout_s=timeout_s)
                except Exception as e:
                    log.warning("shutdown_step_error", component=name, error=str(e))

            # Ask dashboard server to stop so the gather() in start can unwind.
            if self._dashboard_server is not None:
                try:
                    self._dashboard_server.should_exit = True
                except Exception:
                    pass

            # Close all positions
            if self._active_positions and self._executor:
                await _run_shutdown_step(
                    "close_all_positions",
                    self._executor.close_all_positions(reason="bot_shutdown"),
                    timeout_s=10.0,
                )

            # Stop feeds
            for name, feed in [
                ("binance", self._binance),
                ("coinbase", self._coinbase),
                ("bybit", self._bybit),
                ("chainlink", self._chainlink),
            ]:
                if feed:
                    await _run_shutdown_step(f"feed_{name}", feed.stop(), timeout_s=6.0)

            # Stop scanner
            if self._scanner:
                await _run_shutdown_step("scanner", self._scanner.stop(), timeout_s=3.0)

            # Stop Polymarket WS
            if self._pm_ws:
                await _run_shutdown_step("polymarket_ws", self._pm_ws.stop(), timeout_s=6.0)

            # Close gamma session
            if self._gamma:
                await _run_shutdown_step("gamma", self._gamma.close(), timeout_s=3.0)

            # Cancel in-flight web reference tasks.
            for market_id, task in list(self._web_reference_tasks.items()):
                if not task.done():
                    task.cancel()
                self._web_reference_tasks.pop(market_id, None)

            # Close event page client.
            if self._event_page_client:
                await _run_shutdown_step("event_page", self._event_page_client.close(), timeout_s=3.0)

            # Close database
            if self._db:
                await _run_shutdown_step("database", self._db.close(), timeout_s=3.0)

            # Alert
            if self._alerts:
                try:
                    self._alerts.bot_stopped("shutdown")
                except Exception:
                    pass

            log.info("bot_stopped")
        finally:
            self._stopping = False
            self._stopped_event.set()

    def set_dry_run(self, dry_run: bool) -> tuple[bool, str]:
        """Switch execution mode at runtime.

        Returns:
            (success, message)
        """
        target = bool(dry_run)
        if target == self._settings.dry_run:
            return True, f"Already in {'DRY_RUN' if target else 'LIVE'} mode"

        if not target:
            if self._auth is None or not self._auth.is_authenticated:
                return False, "Cannot switch to LIVE without authenticated CLOB credentials"

        self._settings.dry_run = target
        if self._executor is not None:
            self._executor._dry_run = target

        mode = "DRY_RUN" if target else "LIVE"
        log.warning("mode_switched", mode=mode)
        return True, f"Switched to {mode}"

    def get_status(self) -> dict:
        """Get current bot status for dashboard."""
        agg_price = self._aggregator.state.median_price if self._aggregator else 0
        chainlink_price = self._chainlink.chainlink_price if self._chainlink else 0
        display_price = chainlink_price if chainlink_price > 0 else agg_price
        price_source = "chainlink" if chainlink_price > 0 else "aggregated"
        model_status = self._strategy.get_model_status() if self._strategy else {}

        return {
            "running": self._running,
            "dry_run": self._settings.dry_run,
            "mode": "DRY_RUN" if self._settings.dry_run else "LIVE",
            # Prefer Polymarket resolution source for dashboard display.
            "btc_price": display_price,
            "btc_price_source": price_source,
            "btc_price_chainlink": chainlink_price,
            "btc_price_agg": agg_price,
            "btc_direction": self._aggregator.state.direction if self._aggregator else 0,
            "btc_confidence": self._aggregator.state.confidence if self._aggregator else 0,
            "sources_active": self._aggregator.state.sources_active if self._aggregator else 0,
            "active_positions": len(self._active_positions),  # Count of active positions
            "position_ids": list(self._active_positions.values()),  # List of position IDs
            "daily_pnl": self._risk.state.daily_pnl if self._risk else 0,
            "daily_trades": self._risk.state.daily_trades if self._risk else 0,
            "win_rate": self._risk.win_rate if self._risk else 0,
            "total_exposure": self._risk.state.total_exposure_usd if self._risk else 0,
            "is_halted": self._risk.state.is_halted if self._risk else False,
            "tracked_markets": len(self._scanner.tracked_markets) if self._scanner else 0,
            "model_samples": model_status.get("samples", 0),
            "model_accuracy": model_status.get("accuracy", 0.5),
            "model_cells": model_status.get("cells", 0),
        }
