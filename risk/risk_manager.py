"""
Risk Manager - Position sizing, exposure limits, daily loss tracking.
Gate-keeper for all trades. Must approve before execution.
"""

import time
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional
from config.settings import RiskConfig
from utils.logger import get_logger

log = get_logger("risk")


@dataclass
class Position:
    """Active position tracking."""
    position_id: str
    market_id: str
    token_id: str
    side: str           # "UP" or "DOWN"
    entry_price: float
    size_usd: float
    size_shares: float
    entry_time: float
    current_price: float = 0.0
    unrealized_pnl: float = 0.0
    highest_pnl: float = 0.0  # For trailing stop

    @property
    def pnl_pct(self) -> float:
        if self.entry_price <= 0:
            return 0.0
        return (self.current_price - self.entry_price) / self.entry_price

    @property
    def age_seconds(self) -> float:
        return time.time() - self.entry_time

    def update_price(self, price: float):
        self.current_price = price
        self.unrealized_pnl = (price - self.entry_price) * self.size_shares
        if self.unrealized_pnl > self.highest_pnl:
            self.highest_pnl = self.unrealized_pnl


@dataclass
class RiskState:
    """Current risk state."""
    total_exposure_usd: float = 0.0
    daily_pnl: float = 0.0
    daily_trades: int = 0
    daily_wins: int = 0
    positions: Dict[str, Position] = field(default_factory=dict)
    is_halted: bool = False
    halt_reason: str = ""
    consecutive_losses: int = 0


class RiskManager:
    """Manages risk for all trading activity."""

    def __init__(self, config: RiskConfig, is_dry_run_provider: Optional[Callable[[], bool]] = None):
        self._config = config
        self._is_dry_run_provider = is_dry_run_provider or (lambda: False)
        self.state = RiskState()
        self._daily_reset_time: float = 0.0

    def _is_dry_run(self) -> bool:
        try:
            return bool(self._is_dry_run_provider())
        except Exception:
            return False

    def can_trade(self) -> tuple[bool, str]:
        """Check if trading is allowed. Returns (allowed, reason)."""
        is_dry_run = self._is_dry_run()

        if self.state.is_halted:
            if (
                is_dry_run
                and self.state.halt_reason == "daily_loss_limit"
                and self._config.dry_run_ignore_daily_loss_limit
            ) or (
                is_dry_run
                and self.state.halt_reason == "daily_trade_limit"
                and self._config.dry_run_ignore_daily_trade_limit
            ):
                log.warning("dry_run_halt_cleared", reason=self.state.halt_reason)
                self.state.is_halted = False
                self.state.halt_reason = ""
            else:
                return False, f"halted: {self.state.halt_reason}"

        if self._config.max_daily_trades > 0 and self.state.daily_trades >= self._config.max_daily_trades:
            if is_dry_run and self._config.dry_run_ignore_daily_trade_limit:
                log.info(
                    "dry_run_override_daily_trade_limit",
                    trades=self.state.daily_trades,
                    limit=self._config.max_daily_trades,
                )
            else:
                self.state.is_halted = True
                self.state.halt_reason = "daily_trade_limit"
                log.warning(
                    "trading_halted",
                    reason="daily_trade_limit",
                    trades=self.state.daily_trades,
                    limit=self._config.max_daily_trades,
                )
                return False, "daily_trade_limit_hit"

        if self.state.daily_pnl <= -self._config.max_daily_loss_usd:
            if is_dry_run and self._config.dry_run_ignore_daily_loss_limit:
                log.info(
                    "dry_run_override_daily_loss_limit",
                    pnl=self.state.daily_pnl,
                    limit=-self._config.max_daily_loss_usd,
                )
            else:
                self.state.is_halted = True
                self.state.halt_reason = "daily_loss_limit"
                log.warning("trading_halted", reason="daily_loss_limit", pnl=self.state.daily_pnl)
                return False, "daily_loss_limit_hit"

        if len(self.state.positions) >= self._config.max_positions:
            return False, "max_positions_reached"

        if self.state.total_exposure_usd >= self._config.max_total_exposure_usd:
            return False, "max_exposure_reached"

        # Reduce size after consecutive losses
        if self.state.consecutive_losses >= 3:
            log.warning("consecutive_losses", count=self.state.consecutive_losses)

        return True, "ok"


    def calculate_position_size(self, price: float, confidence: float = 0.5) -> float:
        """Calculate position size in USD based on risk parameters."""
        base_size = self._config.max_position_size_usd

        # Scale by confidence (higher confidence = larger position)
        size = base_size * min(confidence, 1.0)

        # Reduce after consecutive losses
        if self.state.consecutive_losses >= 2:
            size *= 0.5
        elif self.state.consecutive_losses >= 4:
            size *= 0.25

        # Don't exceed remaining exposure capacity
        remaining = self._config.max_total_exposure_usd - self.state.total_exposure_usd
        size = min(size, remaining)

        # Minimum viable size
        if size < 5.0:
            return 0.0

        return round(size, 2)

    def approve_trade(
        self,
        market_id: str,
        token_id: str,
        side: str,
        price: float,
        size_usd: float,
    ) -> tuple[bool, str, float]:
        """Approve or reject a trade. Returns (approved, reason, adjusted_size)."""
        can, reason = self.can_trade()
        if not can:
            return False, reason, 0.0

        # Check if already in this market
        for pos in self.state.positions.values():
            if pos.market_id == market_id:
                return False, "already_in_market", 0.0

        # Adjust size if needed
        adjusted = min(size_usd, self._config.max_position_size_usd)
        remaining = self._config.max_total_exposure_usd - self.state.total_exposure_usd
        adjusted = min(adjusted, remaining)

        if adjusted < 5.0:
            return False, "size_too_small", 0.0

        log.info(
            "trade_approved",
            market_id=market_id[:16],
            side=side,
            size=adjusted,
            price=price,
        )
        return True, "approved", adjusted

    def open_position(
        self,
        position_id: str,
        market_id: str,
        token_id: str,
        side: str,
        entry_price: float,
        size_usd: float,
    ) -> Position:
        """Record a new open position."""
        size_shares = size_usd / entry_price if entry_price > 0 else 0

        pos = Position(
            position_id=position_id,
            market_id=market_id,
            token_id=token_id,
            side=side,
            entry_price=entry_price,
            size_usd=size_usd,
            size_shares=size_shares,
            entry_time=time.time(),
            current_price=entry_price,
        )

        self.state.positions[position_id] = pos
        self.state.total_exposure_usd += size_usd
        self.state.daily_trades += 1

        log.info(
            "position_opened",
            id=position_id[:16],
            side=side,
            size=size_usd,
            price=entry_price,
        )
        return pos

    def close_position(self, position_id: str, exit_price: float) -> float:
        """Close a position and return realized P&L."""
        pos = self.state.positions.get(position_id)
        if not pos:
            return 0.0

        pnl = (exit_price - pos.entry_price) * pos.size_shares
        self.state.daily_pnl += pnl
        self.state.total_exposure_usd -= pos.size_usd

        if pnl >= 0:
            self.state.daily_wins += 1
            self.state.consecutive_losses = 0
        else:
            self.state.consecutive_losses += 1

        del self.state.positions[position_id]

        log.info(
            "position_closed",
            id=position_id[:16],
            pnl=f"${pnl:+.2f}",
            daily_pnl=f"${self.state.daily_pnl:+.2f}",
            exit_price=exit_price,
        )
        return pnl

    def get_position(self, position_id: str) -> Optional[Position]:
        return self.state.positions.get(position_id)

    def get_all_positions(self) -> list:
        return list(self.state.positions.values())

    @property
    def win_rate(self) -> float:
        if self.state.daily_trades == 0:
            return 0.0
        return self.state.daily_wins / self.state.daily_trades

    def reset_daily(self):
        """Reset daily counters."""
        self.state.daily_pnl = 0.0
        self.state.daily_trades = 0
        self.state.daily_wins = 0
        self.state.is_halted = False
        self.state.halt_reason = ""
        self.state.consecutive_losses = 0
        self._daily_reset_time = time.time()
        log.info("daily_risk_reset")

    def emergency_halt(self, reason: str = "manual"):
        """Emergency stop - halt all trading."""
        self.state.is_halted = True
        self.state.halt_reason = reason
        log.warning("emergency_halt", reason=reason)
