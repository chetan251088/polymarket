"""
Polymarket WebSocket connection manager.
Handles CLOB orderbook subscriptions and RTDS live price feeds.
Auto-reconnect with exponential backoff.

CLOB WS Protocol (wss://ws-subscriptions-clob.polymarket.com/ws/market):
  Subscribe:  {"assets_ids": ["token_id_1", ...], "type": "market"}
  Events:
    - event_type "book"             -> full orderbook snapshot
    - event_type "price_change"     -> best bid/ask changed
    - event_type "last_trade_price" -> trade occurred

RTDS WS Protocol (wss://ws-live-data.polymarket.com):
  One symbol per connection. Topics: crypto_prices, crypto_prices_chainlink
"""

import ssl
import asyncio
from typing import Callable, Optional, Dict, List, Set
import websockets
import orjson
from config.settings import PolymarketConfig
from utils.logger import get_logger

log = get_logger("pm_ws")

# Windows-compatible SSL context for WebSocket connections
_SSL_CONTEXT = ssl.create_default_context()
_SSL_CONTEXT.check_hostname = True
_SSL_CONTEXT.verify_mode = ssl.CERT_REQUIRED

# App-level ping intervals (separate from websocket protocol ping frames)
CLOB_APP_PING_INTERVAL = 10.0
RTDS_APP_PING_INTERVAL = 5.0

# Type aliases for callback signatures
BookCallback = Callable  # async (asset_id, bids, asks, hash, timestamp) -> None
PriceChangeCallback = Callable  # async (asset_id, changes) -> None
TradeCallback = Callable  # async (asset_id, price, side, size) -> None
RtdsPriceCallback = Callable  # async (source, symbol, price, timestamp) -> None


class PolymarketWebSocket:
    """Manages WebSocket connections to Polymarket CLOB and RTDS.

    CLOB connection streams orderbook events for subscribed prediction
    market tokens. RTDS connections stream external price feeds (Binance
    and Chainlink) used as reference prices for BTC-correlated markets.

    Usage:
        ws = PolymarketWebSocket(config)
        ws.on_book_update(my_book_handler)
        ws.on_price_change(my_price_handler)
        ws.on_trade(my_trade_handler)
        ws.on_rtds_binance_price(my_binance_handler)
        ws.on_rtds_chainlink_price(my_chainlink_handler)
        await ws.subscribe_market("0xabc...")
        await ws.connect()   # blocks until stop() is called
    """

    # CLOB WS endpoint - must end with /ws/market for the market channel
    CLOB_WS_PATH = "ws/market"

    # RTDS topics
    RTDS_TOPIC_BINANCE = "crypto_prices"
    RTDS_TOPIC_CHAINLINK = "crypto_prices_chainlink"

    def __init__(self, config: PolymarketConfig):
        self._config = config
        self._running = False

        # Subscribed token IDs - persisted across reconnects
        self._subscribed_tokens: Set[str] = set()

        # CLOB connection handle
        self._clob_ws: Optional[websockets.WebSocketClientProtocol] = None

        # RTDS connection handles (one per topic)
        self._rtds_binance_ws: Optional[websockets.WebSocketClientProtocol] = None
        self._rtds_chainlink_ws: Optional[websockets.WebSocketClientProtocol] = None

        # Typed callbacks for CLOB events
        self._on_book_update: Optional[BookCallback] = None
        self._on_price_change: Optional[PriceChangeCallback] = None
        self._on_trade: Optional[TradeCallback] = None

        # Typed callbacks for RTDS events
        self._on_rtds_binance_price: Optional[RtdsPriceCallback] = None
        self._on_rtds_chainlink_price: Optional[RtdsPriceCallback] = None

        # Legacy generic callback (backward compat)
        self._on_orderbook_update: Optional[Callable] = None
        self._on_price_update: Optional[Callable] = None

        # Reconnect settings
        self._reconnect_delay = 1.0
        self._max_reconnect_delay = 30.0

    # ------------------------------------------------------------------
    # Callback registration
    # ------------------------------------------------------------------

    def on_book_update(self, callback: BookCallback):
        """Register callback for full orderbook snapshots.

        Callback signature:
            async def handler(data: dict) -> None
                data keys: asset_id, market, buys, sells, hash, timestamp
        """
        self._on_book_update = callback

    def on_price_change(self, callback: PriceChangeCallback):
        """Register callback for best bid/ask price changes.

        Callback signature:
            async def handler(data: dict) -> None
                data keys: asset_id, changes (list of {price, side, size})
        """
        self._on_price_change = callback

    def on_trade(self, callback: TradeCallback):
        """Register callback for last trade events.

        Callback signature:
            async def handler(data: dict) -> None
                data keys: asset_id, price, side, size
        """
        self._on_trade = callback

    def on_rtds_binance_price(self, callback: RtdsPriceCallback):
        """Register callback for Binance BTC price from RTDS.

        Callback signature:
            async def handler(data: dict) -> None
        """
        self._on_rtds_binance_price = callback

    def on_rtds_chainlink_price(self, callback: RtdsPriceCallback):
        """Register callback for Chainlink BTC/USD oracle price from RTDS.

        Callback signature:
            async def handler(data: dict) -> None
        """
        self._on_rtds_chainlink_price = callback

    # Legacy setters for backward compatibility with bot.py
    def on_orderbook_update(self, callback: Callable):
        """Register generic callback for all orderbook updates (legacy)."""
        self._on_orderbook_update = callback

    def on_price_update(self, callback: Callable):
        """Register generic callback for RTDS price updates (legacy)."""
        self._on_price_update = callback

    # ------------------------------------------------------------------
    # Connection lifecycle
    # ------------------------------------------------------------------

    async def connect(self):
        """Start all WebSocket connections. Blocks until stop() is called."""
        self._running = True
        log.info("ws_manager_starting")
        await asyncio.gather(
            self._run_clob_ws(),
            self._run_rtds_binance_ws(),
            self._run_rtds_chainlink_ws(),
        )

    async def stop(self):
        """Stop all WebSocket connections gracefully."""
        self._running = False
        log.info("ws_manager_stopping")

        for ws, name in [
            (self._clob_ws, "clob"),
            (self._rtds_binance_ws, "rtds_binance"),
            (self._rtds_chainlink_ws, "rtds_chainlink"),
        ]:
            if ws is not None:
                try:
                    await ws.close()
                except Exception:
                    pass
        log.info("ws_manager_stopped")

    # ------------------------------------------------------------------
    # CLOB subscription management
    # ------------------------------------------------------------------

    async def subscribe_market(self, token_id: str):
        """Subscribe to CLOB orderbook updates for a token.

        The token_id is stored so subscriptions are re-established on
        reconnect automatically.
        """
        is_new = token_id not in self._subscribed_tokens
        self._subscribed_tokens.add(token_id)
        if is_new and self._clob_ws is not None:
            await self._send_clob_subscribe([token_id], operation="subscribe")

    async def subscribe_markets(self, token_ids: List[str]):
        """Subscribe to CLOB orderbook updates for multiple tokens at once."""
        new_tokens = [t for t in token_ids if t not in self._subscribed_tokens]
        self._subscribed_tokens.update(token_ids)
        if new_tokens and self._clob_ws is not None:
            await self._send_clob_subscribe(new_tokens, operation="subscribe")

    async def unsubscribe_market(self, token_id: str):
        """Unsubscribe from orderbook updates for a token.

        Note: The Polymarket CLOB WS does not support granular
        unsubscription. We remove the token from our tracked set so it
        will not be re-subscribed on reconnect. To fully drop the feed,
        the connection would need to be cycled.
        """
        existed = token_id in self._subscribed_tokens
        self._subscribed_tokens.discard(token_id)
        if existed and self._clob_ws is not None:
            await self._send_clob_subscribe([token_id], operation="unsubscribe")
        log.info("token_unsubscribed", token_id=token_id[:16] + "...")

    async def _send_clob_subscribe(
        self,
        token_ids: List[str],
        operation: str = "subscribe",
        initial: bool = False,
    ):
        """Send the correct CLOB subscription message.

        Initial subscribe on socket open:
            {"assets_ids": [...], "type": "market"}

        Dynamic update on an active socket:
            {"assets_ids": [...], "operation": "subscribe" | "unsubscribe"}
        """
        if not token_ids:
            return
        payload = {"assets_ids": token_ids}
        if initial:
            payload["type"] = "market"
        else:
            payload["operation"] = operation
        msg = orjson.dumps(payload).decode()
        try:
            await self._clob_ws.send(msg)
            log.info(
                "clob_subscribed",
                count=len(token_ids),
                operation="initial" if initial else operation,
                first=token_ids[0][:16] + "..." if token_ids else "",
            )
        except Exception as e:
            log.warning("clob_subscribe_failed", error=str(e))

    async def _run_app_ping(
        self,
        ws: websockets.WebSocketClientProtocol,
        interval_s: float,
        channel: str,
    ):
        """Send app-level 'PING' messages required by Polymarket docs."""
        while self._running and ws.close_code is None:
            await asyncio.sleep(interval_s)
            try:
                await ws.send("PING")
            except Exception as e:
                log.debug("ws_app_ping_failed", channel=channel, error=str(e))
                return

    # ------------------------------------------------------------------
    # CLOB WebSocket loop
    # ------------------------------------------------------------------

    def _build_clob_url(self) -> str:
        """Build the full CLOB WS URL ending with /ws/market."""
        base = self._config.ws_clob_url.rstrip("/")
        # If the configured URL already ends with /ws/market, use as-is
        if base.endswith("/ws/market"):
            return base
        # If it ends with /ws or /ws/, append market
        if base.endswith("/ws"):
            return base + "/market"
        # Otherwise append full path
        return base + "/" + self.CLOB_WS_PATH

    async def _run_clob_ws(self):
        """Run CLOB WebSocket with auto-reconnect and exponential backoff."""
        delay = self._reconnect_delay
        url = self._build_clob_url()

        while self._running:
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**20,  # 1 MB
                    ssl=_SSL_CONTEXT,
                ) as ws:
                    self._clob_ws = ws
                    delay = self._reconnect_delay  # reset on success
                    log.info("clob_ws_connected", url=url)
                    ping_task = asyncio.create_task(
                        self._run_app_ping(ws, CLOB_APP_PING_INTERVAL, "clob")
                    )
                    try:
                        # Re-subscribe all tracked tokens on (re)connect
                        if self._subscribed_tokens:
                            await self._send_clob_subscribe(
                                list(self._subscribed_tokens),
                                initial=True,
                            )

                        # Message loop
                        async for raw_message in ws:
                            await self._handle_clob_message(raw_message)
                    finally:
                        ping_task.cancel()
                        await asyncio.gather(ping_task, return_exceptions=True)

            except websockets.ConnectionClosed as e:
                log.warning(
                    "clob_ws_disconnected",
                    code=e.code,
                    reason=str(e.reason)[:80] if e.reason else "",
                )
            except Exception as e:
                log.error("clob_ws_error", error=str(e))
            finally:
                self._clob_ws = None

            if self._running:
                log.info("clob_ws_reconnecting", delay_s=round(delay, 1))
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_reconnect_delay)

    @staticmethod
    def _parse_ws_json(raw: bytes | str) -> Optional[Dict | List]:
        """Parse JSON websocket frames while ignoring control/non-JSON frames."""
        try:
            text = raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw)
            text = text.strip()
            if not text:
                return None
            if text.upper() in {"PING", "PONG"}:
                return None
            if text[0] not in "{[":
                return None
            return orjson.loads(text)
        except Exception:
            return None

    async def _handle_clob_message(self, raw: bytes | str):
        """Parse a CLOB WS message and route to the correct typed callback."""
        data = self._parse_ws_json(raw)
        if data is None:
            return

        try:
            # Messages can be a single event dict or a list of events
            events = data if isinstance(data, list) else [data]

            for event in events:
                if not isinstance(event, dict):
                    continue
                event_type = event.get("event_type", "")

                if event_type == "book":
                    await self._dispatch_book(event)
                elif event_type == "price_change":
                    await self._dispatch_price_change(event)
                elif event_type == "last_trade_price":
                    await self._dispatch_trade(event)
                elif event_type == "best_bid_ask":
                    await self._dispatch_price_change(event)
                else:
                    # Unknown or control messages (e.g. subscription ack)
                    log.debug(
                        "clob_ws_unknown_event",
                        event_type=event_type,
                        keys=list(event.keys())[:5],
                    )

                # Also fire the legacy generic callback
                if self._on_orderbook_update is not None:
                    try:
                        await self._on_orderbook_update(event)
                    except Exception as e:
                        log.warning("legacy_orderbook_cb_error", error=str(e))
        except Exception as e:
            raw_preview = (raw.decode("utf-8", errors="ignore") if isinstance(raw, bytes) else str(raw))[:80]
            log.warning("clob_ws_parse_error", error=str(e), raw=raw_preview)

    async def _dispatch_book(self, event: dict):
        """Dispatch a full orderbook snapshot event.

        Expected event shape:
        {
            "event_type": "book",
            "asset_id": "0x...",
            "market": "0x...",
            "buys": [{"price": "0.55", "size": "100"}, ...],
            "sells": [{"price": "0.56", "size": "50"}, ...],
            "hash": "...",
            "timestamp": "..."
        }
        """
        if self._on_book_update is None:
            return
        try:
            await self._on_book_update(event)
        except Exception as e:
            log.warning(
                "book_update_cb_error",
                asset_id=event.get("asset_id", "")[:16],
                error=str(e),
            )

    async def _dispatch_price_change(self, event: dict):
        """Dispatch a price change (best bid/ask moved) event.

        Expected event shape:
        {
            "event_type": "price_change",
            "asset_id": "0x...",
            "changes": [{"price": "0.55", "side": "BUY", "size": "100"}, ...]
        }
        """
        if self._on_price_change is None:
            return
        try:
            await self._on_price_change(event)
        except Exception as e:
            log.warning(
                "price_change_cb_error",
                asset_id=event.get("asset_id", "")[:16],
                error=str(e),
            )

    async def _dispatch_trade(self, event: dict):
        """Dispatch a last trade price event.

        Expected event shape:
        {
            "event_type": "last_trade_price",
            "asset_id": "0x...",
            "price": "0.55",
            "side": "BUY",
            "size": "100"
        }
        """
        if self._on_trade is None:
            return
        try:
            await self._on_trade(event)
        except Exception as e:
            log.warning(
                "trade_cb_error",
                asset_id=event.get("asset_id", "")[:16],
                error=str(e),
            )

    # ------------------------------------------------------------------
    # RTDS Binance WebSocket loop
    # ------------------------------------------------------------------

    async def _run_rtds_binance_ws(self):
        """Run RTDS WebSocket for Binance BTC price feed.

        RTDS uses one symbol per connection. This connection subscribes
        to the `crypto_prices` topic which provides Binance spot BTC/USD.
        """
        delay = self._reconnect_delay
        url = self._config.ws_rtds_url

        while self._running:
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**20,
                    ssl=_SSL_CONTEXT,
                ) as ws:
                    self._rtds_binance_ws = ws
                    delay = self._reconnect_delay
                    log.info("rtds_binance_ws_connected")
                    ping_task = asyncio.create_task(
                        self._run_app_ping(ws, RTDS_APP_PING_INTERVAL, "rtds_binance")
                    )
                    try:
                        # Subscribe to Binance BTC feed (RTDS v2 schema)
                        sub_msg = orjson.dumps({
                            "action": "subscribe",
                            "subscriptions": [{
                                "topic": self.RTDS_TOPIC_BINANCE,
                                "type": "update",
                                "filters": "btcusdt",
                            }],
                        }).decode()
                        await ws.send(sub_msg)
                        log.info("rtds_binance_subscribed", topic=self.RTDS_TOPIC_BINANCE)

                        async for raw_message in ws:
                            await self._handle_rtds_message(
                                raw_message,
                                source="binance",
                                typed_cb=self._on_rtds_binance_price,
                            )
                    finally:
                        ping_task.cancel()
                        await asyncio.gather(ping_task, return_exceptions=True)

            except websockets.ConnectionClosed as e:
                log.warning(
                    "rtds_binance_ws_disconnected",
                    code=e.code,
                    reason=str(e.reason)[:80] if e.reason else "",
                )
            except Exception as e:
                log.error("rtds_binance_ws_error", error=str(e))
            finally:
                self._rtds_binance_ws = None

            if self._running:
                log.info("rtds_binance_ws_reconnecting", delay_s=round(delay, 1))
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_reconnect_delay)

    # ------------------------------------------------------------------
    # RTDS Chainlink WebSocket loop
    # ------------------------------------------------------------------

    async def _run_rtds_chainlink_ws(self):
        """Run RTDS WebSocket for Chainlink BTC/USD oracle feed.

        Separate connection from Binance because RTDS supports one
        symbol per connection. This provides the on-chain oracle price
        via the `crypto_prices_chainlink` topic.
        """
        delay = self._reconnect_delay
        url = self._config.ws_rtds_url

        while self._running:
            try:
                async with websockets.connect(
                    url,
                    ping_interval=20,
                    ping_timeout=10,
                    max_size=2**20,
                    ssl=_SSL_CONTEXT,
                ) as ws:
                    self._rtds_chainlink_ws = ws
                    delay = self._reconnect_delay
                    log.info("rtds_chainlink_ws_connected")
                    ping_task = asyncio.create_task(
                        self._run_app_ping(ws, RTDS_APP_PING_INTERVAL, "rtds_chainlink")
                    )
                    try:
                        # Subscribe to Chainlink BTC/USD oracle feed (RTDS v2 schema)
                        sub_msg = orjson.dumps({
                            "action": "subscribe",
                            "subscriptions": [{
                                "topic": self.RTDS_TOPIC_CHAINLINK,
                                "type": "*",
                                "filters": orjson.dumps({"symbol": "btc/usd"}).decode(),
                            }],
                        }).decode()
                        await ws.send(sub_msg)
                        log.info(
                            "rtds_chainlink_subscribed",
                            topic=self.RTDS_TOPIC_CHAINLINK,
                        )

                        async for raw_message in ws:
                            await self._handle_rtds_message(
                                raw_message,
                                source="chainlink",
                                typed_cb=self._on_rtds_chainlink_price,
                            )
                    finally:
                        ping_task.cancel()
                        await asyncio.gather(ping_task, return_exceptions=True)

            except websockets.ConnectionClosed as e:
                log.warning(
                    "rtds_chainlink_ws_disconnected",
                    code=e.code,
                    reason=str(e.reason)[:80] if e.reason else "",
                )
            except Exception as e:
                log.error("rtds_chainlink_ws_error", error=str(e))
            finally:
                self._rtds_chainlink_ws = None

            if self._running:
                log.info("rtds_chainlink_ws_reconnecting", delay_s=round(delay, 1))
                await asyncio.sleep(delay)
                delay = min(delay * 2, self._max_reconnect_delay)

    # ------------------------------------------------------------------
    # RTDS message handler (shared by Binance and Chainlink connections)
    # ------------------------------------------------------------------

    async def _handle_rtds_message(
        self,
        raw: bytes | str,
        source: str,
        typed_cb: Optional[RtdsPriceCallback],
    ):
        """Parse an RTDS price message and dispatch to callbacks."""
        data = self._parse_ws_json(raw)
        if data is None:
            return
        if not isinstance(data, dict):
            return

        # Inject source tag so downstream handlers know the origin
        data["_source"] = source

        # Fire typed callback
        if typed_cb is not None:
            try:
                await typed_cb(data)
            except Exception as e:
                log.warning(
                    "rtds_typed_cb_error",
                    source=source,
                    error=str(e),
                )

        # Fire legacy generic callback
        if self._on_price_update is not None:
            try:
                await self._on_price_update(data)
            except Exception as e:
                log.warning(
                    "legacy_price_cb_error",
                    source=source,
                    error=str(e),
                )

    # ------------------------------------------------------------------
    # Introspection helpers
    # ------------------------------------------------------------------

    @property
    def subscribed_tokens(self) -> Set[str]:
        """Return the set of currently subscribed CLOB token IDs."""
        return set(self._subscribed_tokens)

    @property
    def is_clob_connected(self) -> bool:
        """True if the CLOB WebSocket is currently open."""
        return self._clob_ws is not None and self._clob_ws.open

    @property
    def is_rtds_binance_connected(self) -> bool:
        """True if the RTDS Binance WebSocket is currently open."""
        return self._rtds_binance_ws is not None and self._rtds_binance_ws.open

    @property
    def is_rtds_chainlink_connected(self) -> bool:
        """True if the RTDS Chainlink WebSocket is currently open."""
        return (
            self._rtds_chainlink_ws is not None
            and self._rtds_chainlink_ws.open
        )

    @property
    def is_connected(self) -> bool:
        """True if all WebSocket connections are currently open."""
        return (
            self.is_clob_connected
            and self.is_rtds_binance_connected
            and self.is_rtds_chainlink_connected
        )
