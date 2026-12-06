"""
Binance BTC/USDT WebSocket feed - PRIMARY price source.
Lowest latency, highest volume exchange.
Connects to trade stream for real-time BTC price ticks.
"""

import ssl
import asyncio
import time
from typing import Callable, Optional
import websockets
import orjson
from utils.logger import get_logger

log = get_logger("binance")

BINANCE_WS_URL = "wss://stream.binance.com:9443/ws/btcusdt@trade"
BINANCE_AGG_URL = "wss://stream.binance.com:9443/ws/btcusdt@aggTrade"

# Windows-compatible SSL context for WebSocket connections
_SSL_CONTEXT = ssl.create_default_context()
_SSL_CONTEXT.check_hostname = True
_SSL_CONTEXT.verify_mode = ssl.CERT_REQUIRED


class BinanceFeed:
    """Real-time BTC/USDT price feed from Binance."""

    def __init__(self):
        self._ws = None
        self._running = False
        self._on_tick: Optional[Callable] = None
        self._last_price: float = 0.0
        self._last_time: float = 0.0

    @property
    def last_price(self) -> float:
        return self._last_price

    @property
    def source_name(self) -> str:
        return "binance"

    def on_tick(self, callback: Callable):
        """Register callback: callback(source, price, timestamp, volume)"""
        self._on_tick = callback

    async def connect(self):
        """Start the Binance WebSocket feed."""
        self._running = True
        reconnect_delay = 1.0

        while self._running:
            try:
                async with websockets.connect(
                    BINANCE_AGG_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**16,
                    ssl=_SSL_CONTEXT,
                ) as ws:
                    self._ws = ws
                    reconnect_delay = 1.0
                    log.info("binance_connected")

                    async for message in ws:
                        if not self._running:
                            break
                        try:
                            # Binance aggTrade format:
                            # {"e":"aggTrade","E":ts,"s":"BTCUSDT","a":id,
                            #  "p":"price","q":"qty","f":first_id,"l":last_id,
                            #  "T":trade_time,"m":is_buyer_maker}
                            data = orjson.loads(message)
                            price = float(data["p"])
                            volume = float(data["q"])
                            ts = data["T"] / 1000.0  # ms to seconds

                            self._last_price = price
                            self._last_time = ts

                            if self._on_tick:
                                await self._on_tick("binance", price, ts, volume)

                        except (KeyError, ValueError, TypeError):
                            pass  # Skip malformed messages - speed over safety

            except websockets.ConnectionClosed:
                log.warning("binance_disconnected")
            except Exception as e:
                log.error("binance_error", error=str(e))

            if self._running:
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, 30.0)

    async def stop(self):
        self._running = False
        if self._ws:
            await self._ws.close()
