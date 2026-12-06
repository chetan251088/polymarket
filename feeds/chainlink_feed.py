"""
Chainlink BTC/USD data stream monitor.
This is the RESOLUTION SOURCE for Polymarket BTC markets.
We monitor it to confirm our predictions and detect discrepancies.
Chainlink updates are slower (~1-3s) than exchange feeds.

Uses Polymarket RTDS WebSocket (wss://ws-live-data.polymarket.com)
for real-time Chainlink prices, with HTTP polling fallback.
"""

import ssl
import asyncio
import time
from typing import Callable, Optional
import aiohttp
import websockets
import orjson
from utils.logger import get_logger
from utils.http_client import create_tcp_connector

log = get_logger("chainlink")

# Polymarket Real-Time Data Stream (RTDS) WebSocket
RTDS_WS_URL = "wss://ws-live-data.polymarket.com"
RTDS_TOPIC = "crypto_prices_chainlink"
RTDS_SYMBOL = "btc/usd"
RTDS_APP_PING_INTERVAL = 5.0

# Fallback HTTP polling
FALLBACK_URL = "https://min-api.cryptocompare.com/data/price?fsym=BTC&tsyms=USD"

# How long to wait before falling back to HTTP polling
RTDS_FAILURE_TIMEOUT = 10.0

# Windows-compatible SSL context for WebSocket connections
_SSL_CONTEXT = ssl.create_default_context()
_SSL_CONTEXT.check_hostname = True
_SSL_CONTEXT.verify_mode = ssl.CERT_REQUIRED


class ChainlinkFeed:
    """Monitor Chainlink BTC/USD - the resolution source for Polymarket.

    Primary: RTDS WebSocket (one symbol per connection).
    Fallback: CryptoCompare HTTP polling if RTDS fails for >10 seconds.
    """

    def __init__(self, poll_interval: float = 2.0):
        self._poll_interval = poll_interval
        self._running = False
        self._on_tick: Optional[Callable] = None
        self._last_price: float = 0.0
        self._chainlink_price: float = 0.0
        self._session: Optional[aiohttp.ClientSession] = None
        self._ws: Optional[websockets.WebSocketClientProtocol] = None
        self._last_rtds_update: float = 0.0
        self._rtds_connected_at: float = 0.0
        self._last_app_ping: float = 0.0
        self._rtds_connected: bool = False

    @property
    def last_price(self) -> float:
        return self._last_price

    @property
    def chainlink_price(self) -> float:
        """Latest Chainlink-specific price from RTDS."""
        return self._chainlink_price

    @property
    def source_name(self) -> str:
        return "chainlink"

    def on_tick(self, callback: Callable):
        self._on_tick = callback

    async def _ensure_session(self):
        if self._session is None or self._session.closed:
            connector = create_tcp_connector()

            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=30, connect=10),
            )

    async def _connect_rtds(self) -> bool:
        """Connect to RTDS WebSocket and subscribe to chainlink BTC/USD."""
        try:
            self._ws = await websockets.connect(
                RTDS_WS_URL,
                ping_interval=20,
                ping_timeout=10,
                max_size=2**20,
                ssl=_SSL_CONTEXT,
            )

            # RTDS v2 subscription schema
            subscribe_msg = orjson.dumps({
                "action": "subscribe",
                "subscriptions": [{
                    "topic": RTDS_TOPIC,
                    "type": "*",
                    "filters": orjson.dumps({"symbol": RTDS_SYMBOL}).decode(),
                }],
            }).decode()
            await self._ws.send(subscribe_msg)

            self._rtds_connected = True
            self._rtds_connected_at = time.time()
            log.info("rtds_connected", topic=RTDS_TOPIC, symbol=RTDS_SYMBOL)
            return True

        except Exception as e:
            log.warning("rtds_connect_failed", error=str(e))
            self._rtds_connected = False
            return False

    async def _send_app_ping(self):
        """Send app-level PING as required by RTDS docs."""
        now = time.time()
        if now - self._last_app_ping < RTDS_APP_PING_INTERVAL:
            return
        if self._ws is None or self._ws.close_code is not None:
            return
        try:
            await self._ws.send("PING")
            self._last_app_ping = now
        except Exception as e:
            log.debug("rtds_ping_failed", error=str(e))

    @staticmethod
    def _parse_ws_json(msg: bytes | str) -> Optional[dict]:
        """Parse JSON websocket frames; ignore control/non-JSON text."""
        try:
            text = msg.decode("utf-8", errors="ignore") if isinstance(msg, bytes) else str(msg)
            text = text.strip()
            if not text:
                return None
            if text.upper() in {"PING", "PONG"}:
                return None
            if text[0] not in "{[":
                return None
            data = orjson.loads(text)
            return data if isinstance(data, dict) else None
        except Exception:
            return None

    async def _read_rtds(self):
        """Read price updates from RTDS WebSocket stream."""
        if self._ws is None or self._ws.close_code is not None:
            return

        try:
            msg = await asyncio.wait_for(self._ws.recv(), timeout=5.0)
            data = self._parse_ws_json(msg)
            if data is None:
                return

            price = self._parse_rtds_price(data)
            if price and price > 0:
                self._last_price = price
                self._chainlink_price = price
                self._last_rtds_update = time.time()
                ts = time.time()
                if self._on_tick:
                    await self._on_tick("chainlink", price, ts, 0.0)

        except asyncio.TimeoutError:
            # No message within timeout - that's OK for low-frequency feeds
            pass
        except websockets.exceptions.ConnectionClosed as e:
            if self._running:
                log.warning("rtds_ws_closed", code=e.code, reason=str(e.reason)[:120] if e.reason else "")
            self._rtds_connected = False
        except Exception as e:
            log.warning("rtds_read_error", error=str(e))
            self._rtds_connected = False

    def _parse_rtds_price(self, data: dict) -> Optional[float]:
        """Parse price from RTDS message payload.

        RTDS can return various message formats. Try common fields.
        """
        if not isinstance(data, dict):
            return None

        # Direct price field
        price = data.get("price")
        if price is not None:
            try:
                return float(price)
            except (ValueError, TypeError):
                pass

        # Nested data payload
        payload = data.get("data") or data.get("payload")
        if isinstance(payload, str):
            try:
                payload = orjson.loads(payload)
            except Exception:
                payload = None
        if isinstance(payload, dict):
            price = payload.get("value") or payload.get("price") or payload.get("answer")
            if price is not None:
                try:
                    return float(price)
                except (ValueError, TypeError):
                    pass

            # Some RTDS responses provide batches in payload.data
            rows = payload.get("data")
            if isinstance(rows, list) and rows:
                last = rows[-1]
                if isinstance(last, dict):
                    price = last.get("value") or last.get("price")
                    if price is not None:
                        try:
                            return float(price)
                        except (ValueError, TypeError):
                            pass

        # Array of prices (take latest)
        prices = data.get("prices")
        if isinstance(prices, list) and prices:
            last = prices[-1]
            if isinstance(last, dict):
                price = last.get("price") or last.get("value")
                if price is not None:
                    try:
                        return float(price)
                    except (ValueError, TypeError):
                        pass
            elif isinstance(last, (int, float)):
                return float(last)

        return None

    async def _fetch_fallback_price(self) -> Optional[float]:
        """Fetch BTC/USD price from CryptoCompare (HTTP fallback)."""
        await self._ensure_session()
        try:
            async with self._session.get(FALLBACK_URL) as resp:
                if resp.status == 200:
                    data = orjson.loads(await resp.read())
                    return float(data.get("USD", 0))
        except Exception as e:
            log.debug("fallback_fetch_error", error=str(e))
        return None

    async def _poll_fallback(self):
        """HTTP polling fallback when RTDS is unavailable."""
        price = await self._fetch_fallback_price()
        if price and price > 0:
            self._last_price = price
            ts = time.time()
            if self._on_tick:
                await self._on_tick("chainlink", price, ts, 0.0)

    def _rtds_stale(self) -> bool:
        """Check if RTDS data is stale (no update in >RTDS_FAILURE_TIMEOUT seconds)."""
        if not self._rtds_connected:
            return True
        # Allow a grace window right after connect before first price arrives
        reference_ts = self._last_rtds_update or self._rtds_connected_at
        if reference_ts == 0:
            return True
        return (time.time() - reference_ts) > RTDS_FAILURE_TIMEOUT

    async def connect(self):
        """Start monitoring Chainlink BTC/USD via RTDS WebSocket with HTTP fallback."""
        self._running = True
        log.info("chainlink_monitor_started", mode="rtds+fallback")

        while self._running:
            try:
                # Try RTDS WebSocket first
                if not self._rtds_connected:
                    connected = await self._connect_rtds()
                    if not connected:
                        # RTDS failed - use fallback polling
                        log.debug("using_http_fallback")
                        await self._poll_fallback()
                        await asyncio.sleep(self._poll_interval)
                        continue

                # Read from RTDS
                await self._read_rtds()
                await self._send_app_ping()

                # If RTDS is stale, supplement with fallback
                if self._running and self._rtds_stale():
                    reference_ts = self._last_rtds_update or self._rtds_connected_at or time.time()
                    log.info("rtds_stale_switching_to_fallback",
                             last_update_ago=f"{time.time() - reference_ts:.1f}s")
                    self._rtds_connected = False
                    self._rtds_connected_at = 0.0
                    # Close stale WS
                    if self._ws and self._ws.close_code is None:
                        await self._ws.close()
                    self._ws = None
                    # Immediate fallback poll
                    await self._poll_fallback()

            except Exception as e:
                log.warning("chainlink_loop_error", error=str(e))
                self._rtds_connected = False
                await asyncio.sleep(self._poll_interval)

    async def stop(self):
        self._running = False
        if self._ws and self._ws.close_code is None:
            await self._ws.close()
        if self._session and not self._session.closed:
            await self._session.close()
