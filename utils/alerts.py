"""
Alerting module - Telegram notifications for trades, P&L, errors.
Non-blocking: alerts are fire-and-forget, never block the trading loop.
"""

import asyncio
from typing import Optional
from utils.logger import get_logger

log = get_logger("alerts")


class AlertManager:
    """Sends alerts via Telegram (non-blocking)."""

    def __init__(self, bot_token: str = "", chat_id: str = "", enabled: bool = False):
        self._bot_token = bot_token
        self._chat_id = chat_id
        self._enabled = enabled and bool(bot_token) and bool(chat_id)
        self._bot = None

    async def initialize(self):
        if not self._enabled:
            log.info("alerts_disabled")
            return
        try:
            from telegram import Bot
            self._bot = Bot(token=self._bot_token)
            log.info("telegram_alerts_initialized")
        except Exception as e:
            log.warning("telegram_init_failed", error=str(e))
            self._enabled = False

    async def _send(self, message: str):
        if not self._enabled or not self._bot:
            return
        try:
            await self._bot.send_message(
                chat_id=self._chat_id,
                text=message,
                parse_mode="HTML",
            )
        except Exception as e:
            log.warning("telegram_send_failed", error=str(e))

    def send_async(self, message: str):
        """Fire-and-forget alert - never blocks."""
        if not self._enabled:
            return
        try:
            loop = asyncio.get_running_loop()
            loop.create_task(self._send(message))
        except RuntimeError:
            pass  # No event loop - skip

    def trade_opened(self, market: str, side: str, size: float, price: float):
        self.send_async(
            f"🟢 <b>TRADE OPENED</b>\n"
            f"Market: {market}\n"
            f"Side: {side} | Size: ${size:.2f} | Price: {price:.4f}"
        )

    def trade_closed(self, market: str, pnl: float, reason: str):
        emoji = "🟢" if pnl >= 0 else "🔴"
        self.send_async(
            f"{emoji} <b>TRADE CLOSED</b>\n"
            f"Market: {market}\n"
            f"P&L: ${pnl:+.2f} | Reason: {reason}"
        )

    def daily_summary(self, total_pnl: float, trades: int, win_rate: float):
        self.send_async(
            f"📊 <b>DAILY SUMMARY</b>\n"
            f"P&L: ${total_pnl:+.2f}\n"
            f"Trades: {trades} | Win Rate: {win_rate:.1%}"
        )

    def error(self, message: str):
        self.send_async(f"🚨 <b>ERROR</b>\n{message}")

    def bot_started(self, dry_run: bool):
        mode = "DRY RUN" if dry_run else "LIVE"
        self.send_async(f"🤖 <b>Bot Started</b> [{mode}]")

    def bot_stopped(self, reason: str = "manual"):
        self.send_async(f"⛔ <b>Bot Stopped</b> - {reason}")
