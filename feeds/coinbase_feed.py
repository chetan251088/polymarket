"""
Coinbase BTC/USD WebSocket feed - SECONDARY price source.
Important for USD pair pricing (Chainlink uses USD).
"""

import ssl
import asyncio
from typing import Callable, Optional
import websockets
import orjson
from utils.logger import get_logger

log = get_logger("coinbase")

COINBASE_WS_URL = "wss://ws-feed.exchange.coinbase.com"

# Windows-compatible SSL context for WebSocket connections
_SSL_CONTEXT = ssl.create_default_context()
_SSL_CONTEXT.check_hostname = True
_SSL_CONTEXT.verify_mode = ssl.CERT_REQUIRED


class CoinbaseFeed:
    """Real-time BTC/USD price feed from Coinbase."""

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
        return "coinbase"

    def on_tick(self, callback: Callable):
        self._on_tick = callback

    async def connect(self):
        self._running = True
        reconnect_delay = 1.0

        while self._running:
            try:
                async with websockets.connect(
                    COINBASE_WS_URL,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**16,
                    ssl=_SSL_CONTEXT,
                ) as ws:
                    self._ws = ws
                    reconnect_delay = 1.0

                    # Subscribe to BTC-USD matches (trades)
                    subscribe_msg = orjson.dumps({
                        "type": "subscribe",
                        "product_ids": ["BTC-USD"],
                        "channels": ["matches"],
                    }).decode()
                    await ws.send(subscribe_msg)
                    log.info("coinbase_connected")

                    async for message in ws:
                        if not self._running:
                            break
                        try:
                            data = orjson.loads(message)
                            if data.get("type") == "match" or data.get("type") == "last_match":
                                price = float(data["price"])
                                volume = float(data.get("size", 0))
                                # Coinbase timestamps are ISO format
                                import time
                                ts = time.time()

                                self._last_price = price

                                if self._on_tick:
                                    await self._on_tick("coinbase", price, ts, volume)

                        except (KeyError, ValueError, TypeError):
                            pass

            except websockets.ConnectionClosed:
                log.warning("coinbase_disconnected")
            except Exception as e:
                log.error("coinbase_error", error=str(e))

            if self._running:
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, 30.0)

    async def stop(self):
        self._running = False
        if self._ws:
            await self._ws.close()
