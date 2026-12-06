"""
Bybit BTC/USDT WebSocket feed - TERTIARY price source for redundancy.
"""

import ssl
import asyncio
from typing import Callable, Optional
import websockets
import orjson
from utils.logger import get_logger

log = get_logger("bybit")

BYBIT_WS_URL = "wss://stream.bybit.com/v5/public/spot"

# Windows-compatible SSL context for WebSocket connections
_SSL_CONTEXT = ssl.create_default_context()
_SSL_CONTEXT.check_hostname = True
_SSL_CONTEXT.verify_mode = ssl.CERT_REQUIRED


class BybitFeed:
    """Real-time BTC/USDT price feed from Bybit."""

    def __init__(self):
        self._ws = None
        self._running = False
        self._on_tick: Optional[Callable] = None
        self._last_price: float = 0.0

    @property
    def last_price(self) -> float:
        return self._last_price

    @property
    def source_name(self) -> str:
        return "bybit"

    def on_tick(self, callback: Callable):
        self._on_tick = callback

    async def connect(self):
        self._running = True
        reconnect_delay = 1.0

        while self._running:
            try:
                async with websockets.connect(
                    BYBIT_WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**16,
                    ssl=_SSL_CONTEXT,
                ) as ws:
                    self._ws = ws
                    reconnect_delay = 1.0

                    # Subscribe to BTC/USDT trades
                    subscribe_msg = orjson.dumps({
                        "op": "subscribe",
                        "args": ["publicTrade.BTCUSDT"],
                    }).decode()
                    await ws.send(subscribe_msg)
                    log.info("bybit_connected")

                    async for message in ws:
                        if not self._running:
                            break
                        try:
                            data = orjson.loads(message)
                            if data.get("topic") == "publicTrade.BTCUSDT":
                                trades = data.get("data", [])
                                for trade in trades:
                                    price = float(trade["p"])
                                    volume = float(trade.get("v", 0))
                                    ts = float(trade.get("T", 0)) / 1000.0

                                    self._last_price = price

                                    if self._on_tick:
                                        await self._on_tick("bybit", price, ts, volume)

                        except (KeyError, ValueError, TypeError):
                            pass

            except websockets.ConnectionClosed:
                log.warning("bybit_disconnected")
            except Exception as e:
                log.error("bybit_error", error=str(e))

            if self._running:
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, 30.0)

    async def stop(self):
        self._running = False
        if self._ws:
            await self._ws.close()
