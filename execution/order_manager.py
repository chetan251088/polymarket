"""
Order execution manager.
Handles order creation, submission, and tracking.
Uses market orders for speed in scalping mode.
"""

import asyncio
import time
import uuid
from typing import Optional, Dict, Any
from dataclasses import dataclass

from api.clob_client import ClobApiClient
from config.settings import ScalpConfig
from risk.risk_manager import RiskManager
from strategy.strategies.btc_scalp import ScalpSignal, SignalType
from utils.logger import get_logger
from utils.alerts import AlertManager

log = get_logger("execution")


@dataclass
class OrderRecord:
    """Record of a submitted order."""
    order_id: str
    position_id: str
    token_id: str
    market_id: str
    side: str
    price: float
    size_usd: float
    size_shares: float
    status: str = "pending"
    fill_price: float = 0.0
    submitted_at: float = 0.0
    filled_at: float = 0.0


class OrderManager:
    """Manages order execution for the trading bot."""

    def __init__(
        self,
        clob_client: ClobApiClient,
        risk_manager: RiskManager,
        alerts: AlertManager,
        scalp_config: Optional[ScalpConfig] = None,
        dry_run: bool = True,
    ):
        self._clob = clob_client
        self._risk = risk_manager
        self._alerts = alerts
        self._dry_run = dry_run
        self._scalp = scalp_config or ScalpConfig()
        self._orders: Dict[str, OrderRecord] = {}
        self._entry_inflight_markets: set[str] = set()
        self._exit_inflight_positions: set[str] = set()
        self._entry_slot_lock = asyncio.Lock()

    async def execute_entry(self, signal: ScalpSignal) -> Optional[str]:
        """Execute an entry order from a scalp signal. Returns position_id or None."""
        if signal.signal_type not in (SignalType.BUY_UP, SignalType.BUY_DOWN):
            return None
        if not signal.market_id or not signal.token_id:
            log.warning("skip_entry_missing_market_or_token")
            return None

        got_slot = await self._acquire_entry_slot(signal.market_id)
        if not got_slot:
            log.debug("skip_entry_inflight", market_id=signal.market_id[:16])
            return None

        try:
            side = "UP" if signal.signal_type == SignalType.BUY_UP else "DOWN"

            # Calculate position size
            risk_size = self._risk.calculate_position_size(signal.price, signal.confidence)
            size_usd = risk_size
            if signal.size > 0 and risk_size > 0:
                # Keep risk-manager downsizing (e.g., after loss streak), but allow
                # strategy to request a smaller amount when confidence is moderate.
                size_usd = min(signal.size, risk_size)
            if size_usd <= 0:
                log.info("skip_entry_zero_size", reason="size_too_small")
                return None

            # Risk approval
            approved, reason, adjusted_size = self._risk.approve_trade(
                market_id=signal.market_id,
                token_id=signal.token_id,
                side=side,
                price=signal.price,
                size_usd=size_usd,
            )

            if not approved:
                log.info("trade_rejected", reason=reason)
                return None

            # Generate IDs
            position_id = f"pos_{uuid.uuid4().hex[:12]}"
            size_shares = adjusted_size / signal.price if signal.price > 0 else 0

            # Check orderbook depth and calculate expected fill price
            depth_check = await self._check_orderbook_depth(
                signal.token_id, size_shares, "BUY"
            )
            log.info(
                "exec_price_line",
                phase="entry",
                token=signal.token_id[:16],
                best_bid=depth_check["best_bid"],
                best_ask=depth_check["best_ask"],
                est_entry=depth_check["expected_price"],
                limit=depth_check["limit_price"],
                signal_px=signal.price,
            )
            if not depth_check["sufficient"]:
                log.info(
                    "skip_entry_thin_liquidity",
                    token=signal.token_id[:16],
                    required=f"${adjusted_size:.2f}",
                    available=f"${depth_check['available_usd']:.2f}",
                    slippage=f"{depth_check['slippage_pct']:.2%}",
                )
                return None

            spread_pct = float(depth_check.get("spread_pct", 0.0) or 0.0)
            base_required_edge = signal.required_edge_pct if signal.required_edge_pct > 0 else self._scalp.min_edge_pct
            required_edge = self._required_entry_edge(spread_pct, base_required_edge)
            log.info(
                "entry_filter_check",
                market_id=signal.market_id[:16],
                token=signal.token_id[:16],
                edge=f"{signal.edge_pct:.2%}",
                required=f"{required_edge:.2%}",
                base_required=f"{base_required_edge:.2%}",
                spread=f"{spread_pct:.2%}",
                max_spread=f"{self._scalp.max_entry_spread_pct:.2%}",
                win_prob=f"{signal.win_probability:.2%}" if signal.win_probability > 0 else "",
                market_prob=f"{signal.market_probability:.2%}" if signal.market_probability > 0 else "",
                force_entry=signal.force_entry,
                reentry=signal.is_reentry,
            )

            if spread_pct > self._scalp.max_entry_spread_pct:
                log.info(
                    "skip_entry_wide_spread",
                    market_id=signal.market_id[:16],
                    token=signal.token_id[:16],
                    spread=f"{spread_pct:.2%}",
                    max_spread=f"{self._scalp.max_entry_spread_pct:.2%}",
                )
                return None

            expected_fill_price = depth_check["expected_price"]

            # Price sanity check: reject if actual fill price diverges too far
            # from the model's signal price. This catches cases where the model
            # thinks fair value is 0.49 but market is at 0.68 — no real edge.
            _MAX_SIGNAL_PRICE_DIVERGENCE = 0.30  # 30% max divergence
            if (
                expected_fill_price > 0
                and signal.price > 0
                and abs(expected_fill_price - signal.price) / signal.price > _MAX_SIGNAL_PRICE_DIVERGENCE
            ):
                log.info(
                    "skip_entry_price_sanity",
                    market_id=signal.market_id[:16],
                    token=signal.token_id[:16],
                    signal_px=signal.price,
                    market_px=expected_fill_price,
                    divergence=f"{abs(expected_fill_price - signal.price) / signal.price:.2%}",
                    max_divergence=f"{_MAX_SIGNAL_PRICE_DIVERGENCE:.2%}",
                )
                return None

            if (not signal.force_entry) and signal.edge_pct < required_edge:
                log.info(
                    "skip_entry_edge_below_required",
                    market_id=signal.market_id[:16],
                    token=signal.token_id[:16],
                    edge=f"{signal.edge_pct:.2%}",
                    required=f"{required_edge:.2%}",
                    spread=f"{spread_pct:.2%}",
                )
                return None


            # Clean up any stale open BUY orders on this token to avoid duplicate resting orders.
            if not self._dry_run:
                await self._cancel_open_orders_for_token(signal.token_id, side="BUY")

            # Submit FOK order for entry (fill-or-kill - must execute immediately).
            # Use the worst price required across consumed levels, not weighted average.
            order_price = min(depth_check["limit_price"], 0.99)

            response = await self._clob.create_and_post_order(
                token_id=signal.token_id,
                price=order_price,
                size=size_shares,
                side="BUY",
                order_type="FOK",  # Fill-Or-Kill for scalping speed
            )

            order_id = response.get("orderID", f"dry_{position_id}")
            status = self._extract_order_status(response)
            is_filled = (
                self._dry_run
                or self._is_filled_status(status)
                or status in {"unknown", ""}
            )

            # Live entry must be filled immediately; never treat resting/open as a position.
            if not is_filled:
                await self._safe_cancel(order_id, reason=f"entry_not_filled_{status}")
                log.info(
                    "entry_not_filled",
                    order_id=order_id[:16],
                    status=status,
                    market_id=signal.market_id[:16],
                    token=signal.token_id[:16],
                    order_price=order_price,
                    expected=expected_fill_price,
                )
                return None

            # Record order
            order = OrderRecord(
                order_id=order_id,
                position_id=position_id,
                token_id=signal.token_id,
                market_id=signal.market_id,
                side=side,
                price=signal.price,
                size_usd=adjusted_size,
                size_shares=size_shares,
                status="filled" if is_filled else status,
                fill_price=order_price,
                submitted_at=time.time(),
                filled_at=time.time() if is_filled else 0.0,
            )
            self._orders[order_id] = order

            # Record position in risk manager
            # Use executable estimate instead of model signal mark for P&L accuracy.
            entry_price_for_risk = expected_fill_price if expected_fill_price > 0 else signal.price
            self._risk.open_position(
                position_id=position_id,
                market_id=signal.market_id,
                token_id=signal.token_id,
                side=side,
                entry_price=entry_price_for_risk,
                size_usd=adjusted_size,
            )

            # Alert
            self._alerts.trade_opened(
                market=signal.market_id[:20],
                side=side,
                size=adjusted_size,
                price=signal.price,
            )

            log.info(
                "entry_executed",
                position_id=position_id,
                side=side,
                size=adjusted_size,
                price=signal.price,
                confidence=f"{signal.confidence:.2f}",
                edge=f"{signal.edge_pct:.2%}",
                win_prob=f"{signal.win_probability:.2%}" if signal.win_probability > 0 else "",
                market_prob=f"{signal.market_probability:.2%}" if signal.market_probability > 0 else "",
                price_to_beat=f"${signal.price_to_beat:,.2f}" if signal.price_to_beat > 0 else "",
                delta=f"${signal.distance_to_beat:+.2f}" if signal.price_to_beat > 0 else "",
                force_entry=signal.force_entry,
                reentry=signal.is_reentry,
                btc_price=signal.btc_price,
            )

            return position_id

        except Exception as e:
            log.error("entry_failed", error=str(e))
            return None
        finally:
            await self._release_entry_slot(signal.market_id)

    async def execute_exit(self, position_id: str, reason: str = "") -> float:
        """Execute an exit order. Returns realized P&L."""
        got_slot = await self._acquire_exit_slot(position_id)
        if not got_slot:
            log.debug("skip_exit_inflight", position_id=position_id[:16])
            return 0.0

        pos = self._risk.get_position(position_id)
        if not pos:
            log.warning("exit_no_position", position_id=position_id)
            await self._release_exit_slot(position_id)
            return 0.0

        try:
            # Check orderbook depth for exit
            depth_check = await self._check_orderbook_depth(
                pos.token_id, pos.size_shares, "SELL"
            )
            log.info(
                "exec_price_line",
                phase="exit",
                token=pos.token_id[:16],
                best_bid=depth_check["best_bid"],
                best_ask=depth_check["best_ask"],
                est_exit=depth_check["expected_price"],
                limit=depth_check["limit_price"],
                mark_px=pos.current_price,
            )
            if not depth_check["sufficient"]:
                log.warning(
                    "exit_thin_liquidity",
                    token=pos.token_id[:16],
                    position_id=position_id[:16],
                    available=f"${depth_check['available_usd']:.2f}",
                )
                return 0.0
            exit_limit_price = depth_check["limit_price"]
            # For risk/P&L accounting use expected executable average, not worst limit.
            exit_price = depth_check["expected_price"] if depth_check["expected_price"] > 0 else exit_limit_price

            # For exit, use FAK (fill-and-kill) to allow partial fills
            # This ensures we can exit even if liquidity is fragmented
            response = await self._clob.create_and_post_order(
                token_id=pos.token_id,
                price=exit_limit_price,
                size=pos.size_shares,
                side="SELL",
                order_type="FAK",  # Fill-And-Kill for exits (partial fills OK)
            )

            # Close position in risk manager
            pnl = self._risk.close_position(position_id, exit_price)

            # Alert
            self._alerts.trade_closed(
                market=pos.market_id[:20],
                pnl=pnl,
                reason=reason,
            )

            log.info(
                "exit_executed",
                position_id=position_id,
                pnl=f"${pnl:+.2f}",
                reason=reason,
                hold_time=f"{pos.age_seconds:.0f}s",
            )

            return pnl

        except Exception as e:
            log.error("exit_failed", error=str(e), position_id=position_id)
            return 0.0
        finally:
            await self._release_exit_slot(position_id)

    async def close_all_positions(self, reason: str = "emergency") -> float:
        """Close all open positions immediately."""
        total_pnl = 0.0
        positions = self._risk.get_all_positions()

        for pos in positions:
            pnl = await self.execute_exit(pos.position_id, reason=reason)
            total_pnl += pnl

        log.warning("all_positions_closed", total_pnl=f"${total_pnl:+.2f}", reason=reason)
        return total_pnl

    async def _check_orderbook_depth(
        self, token_id: str, size_shares: float, side: str
    ) -> Dict:
        """Check orderbook depth and calculate expected fill price including slippage.

        Returns dict with:
        - sufficient: bool - whether liquidity is sufficient
        - expected_price: float - weighted average fill price
        - limit_price: float - aggressive limit needed to cross required depth
        - slippage_pct: float - slippage from best price
        - available_usd: float - total liquidity available
        """
        MAX_SLIPPAGE_PCT = 0.02  # 2% max slippage threshold
        PRICE_TICK = 0.001

        try:
            depth = await self._clob.get_orderbook_depth(token_id)

            # For BUY, we consume asks (sellers)
            # For SELL, we consume bids (buyers)
            levels = depth["asks"] if side == "BUY" else depth["bids"]
            best_bid = depth["bids"][0]["price"] if depth.get("bids") else 0.0
            best_ask = depth["asks"][0]["price"] if depth.get("asks") else 0.0
            spread_pct = self._calc_spread_pct(best_bid, best_ask)

            if not levels:
                return {
                    "sufficient": False,
                    "expected_price": 0.0,
                    "limit_price": 0.0,
                    "slippage_pct": 1.0,
                    "available_usd": 0.0,
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "spread_pct": spread_pct,
                }

            # Calculate weighted average fill price
            remaining_shares = size_shares
            weighted_price_sum = 0.0
            filled_shares = 0.0
            best_price = levels[0]["price"]
            worst_consumed_price = best_price

            for level in levels:
                price = level["price"]
                available = level["size"]

                if remaining_shares <= 0:
                    break

                fill_at_level = min(remaining_shares, available)
                weighted_price_sum += fill_at_level * price
                filled_shares += fill_at_level
                remaining_shares -= fill_at_level
                worst_consumed_price = price

            if filled_shares < size_shares * 0.95:  # Need at least 95% fill
                return {
                    "sufficient": False,
                    "expected_price": best_price,
                    "limit_price": best_price,
                    "slippage_pct": 1.0,
                    "available_usd": filled_shares * (weighted_price_sum / filled_shares if filled_shares > 0 else 0),
                    "best_bid": best_bid,
                    "best_ask": best_ask,
                    "spread_pct": spread_pct,
                }

            expected_price = weighted_price_sum / filled_shares
            slippage_pct = abs(expected_price - best_price) / best_price if best_price > 0 else 0

            # Aggressive limit to cross the full required depth.
            # BUY: pay slightly above worst consumed ask.
            # SELL: accept slightly below worst consumed bid.
            if side == "BUY":
                limit_price = min(worst_consumed_price + PRICE_TICK, 0.99)
            else:
                limit_price = max(worst_consumed_price - PRICE_TICK, 0.01)

            # Check slippage threshold
            sufficient = slippage_pct <= MAX_SLIPPAGE_PCT

            return {
                "sufficient": sufficient,
                "expected_price": expected_price,
                "limit_price": limit_price,
                "slippage_pct": slippage_pct,
                "available_usd": filled_shares * expected_price,
                "best_bid": best_bid,
                "best_ask": best_ask,
                "spread_pct": spread_pct,
            }

        except Exception as e:
            log.warning("depth_check_failed", error=str(e), token=token_id[:16])
            # Fail closed on depth errors: do not place blind orders.
            return {
                "sufficient": False,
                "expected_price": 0.0,
                "limit_price": 0.0,
                "slippage_pct": 1.0,
                "available_usd": 0.0,
                "best_bid": 0.0,
                "best_ask": 0.0,
                "spread_pct": 1.0,
            }

    def _required_entry_edge(self, spread_pct: float, base_required_edge: float) -> float:
        spread_buffer = max(
            self._scalp.edge_spread_buffer_min_pct,
            spread_pct * self._scalp.edge_spread_buffer_mult,
        )
        return base_required_edge + spread_buffer

    @staticmethod
    def _calc_spread_pct(best_bid: float, best_ask: float) -> float:
        if best_bid <= 0 or best_ask <= 0:
            return 1.0
        spread = max(best_ask - best_bid, 0.0)
        mid = (best_bid + best_ask) / 2.0
        if mid <= 0:
            return 1.0
        return spread / mid

    async def _acquire_entry_slot(self, market_id: str) -> bool:
        """Prevent duplicate concurrent entries for the same market."""
        async with self._entry_slot_lock:
            if market_id in self._entry_inflight_markets:
                return False
            self._entry_inflight_markets.add(market_id)
            return True

    async def _release_entry_slot(self, market_id: str):
        async with self._entry_slot_lock:
            self._entry_inflight_markets.discard(market_id)

    async def _acquire_exit_slot(self, position_id: str) -> bool:
        async with self._entry_slot_lock:
            if position_id in self._exit_inflight_positions:
                return False
            self._exit_inflight_positions.add(position_id)
            return True

    async def _release_exit_slot(self, position_id: str):
        async with self._entry_slot_lock:
            self._exit_inflight_positions.discard(position_id)

    @staticmethod
    def _extract_order_status(response: Dict[str, Any]) -> str:
        """Best-effort extraction of order status across response shapes."""
        if not isinstance(response, dict):
            return "unknown"

        for key in ("status", "orderStatus", "state"):
            value = response.get(key)
            if isinstance(value, str) and value:
                return value.lower()

        order_obj = response.get("order")
        if isinstance(order_obj, dict):
            for key in ("status", "orderStatus", "state"):
                value = order_obj.get(key)
                if isinstance(value, str) and value:
                    return value.lower()

        return "unknown"

    @staticmethod
    def _is_filled_status(status: str) -> bool:
        return status in {"filled", "matched", "executed"}

    async def _safe_cancel(self, order_id: str, reason: str = ""):
        """Cancel best-effort; never raise into the hot path."""
        if self._dry_run or not order_id:
            return
        try:
            await self._clob.cancel_order(order_id)
            log.info("order_cancelled", order_id=order_id[:16], reason=reason)
        except Exception as e:
            log.warning("order_cancel_failed", order_id=order_id[:16], error=str(e))

    async def _cancel_open_orders_for_token(self, token_id: str, side: str = "BUY"):
        """Cancel stale open/resting orders for the same token and side."""
        try:
            open_orders = await self._clob.get_open_orders()
        except Exception as e:
            log.warning("open_orders_fetch_failed", token=token_id[:16], error=str(e))
            return

        target_side = side.upper()
        open_states = {"resting", "open", "live", "pending", "unfilled", "partially_filled"}

        for order in open_orders:
            if not isinstance(order, dict):
                continue
            order_token = str(order.get("tokenID") or order.get("token_id") or "")
            order_side = str(order.get("side") or "").upper()
            order_status = str(
                order.get("status")
                or order.get("orderStatus")
                or order.get("state")
                or ""
            ).lower()
            order_id = str(order.get("id") or order.get("orderID") or "")

            if (
                order_token == token_id
                and order_side == target_side
                and order_status in open_states
                and order_id
            ):
                await self._safe_cancel(order_id, reason="stale_same_token")
