"""
CLOB REST API wrapper using py-clob-client.
Handles order management, prices, orderbooks with retry logic.
"""

import asyncio
from typing import Optional, Dict, List, Any, Tuple
from config.settings import Settings
from api.auth import PolymarketAuth
from utils.logger import get_logger

log = get_logger("clob")

# Map string order types to py_clob_client OrderType enum values.
# FAK (Fill-And-Kill) is not a native py_clob_client type; we fall back to FOK.
_ORDER_TYPE_MAP = {
    "GTC": "GTC",
    "GTD": "GTD",
    "FOK": "FOK",
    "FAK": "FOK",  # FAK not in py_clob_client, use FOK as fallback
}


class ClobApiClient:
    """Async wrapper around py-clob-client for order management."""

    def __init__(self, auth: PolymarketAuth, settings: Settings):
        self._auth = auth
        self._settings = settings
        self._max_retries = 3
        self._retry_delay = 0.5

    def _get_client(self):
        return self._auth.get_client()

    async def _retry(self, func, *args, **kwargs):
        """Execute with retry and exponential backoff."""
        for attempt in range(self._max_retries):
            try:
                # py-clob-client is sync, run in executor to not block
                loop = asyncio.get_running_loop()
                result = await loop.run_in_executor(None, lambda: func(*args, **kwargs))
                return result
            except Exception as e:
                if attempt == self._max_retries - 1:
                    log.error("api_call_failed", func=func.__name__, error=str(e))
                    raise
                delay = self._retry_delay * (2 ** attempt)
                log.warning("api_retry", func=func.__name__, attempt=attempt + 1, delay=delay)
                await asyncio.sleep(delay)

    @staticmethod
    def _resolve_order_type(order_type: str):
        """Resolve a string order type to py_clob_client OrderType enum.

        Supports GTC, GTD, FOK, and FAK (FAK falls back to FOK).
        """
        from py_clob_client.clob_types import OrderType

        mapped = _ORDER_TYPE_MAP.get(order_type.upper(), "GTC")

        if mapped == "GTD":
            return OrderType.GTD
        elif mapped == "FOK":
            return OrderType.FOK
        else:
            return OrderType.GTC

    async def get_market(self, token_id: str) -> Dict:
        """Get market info by token ID."""
        client = self._get_client()
        return await self._retry(client.get_market, token_id)

    async def get_orderbook(self, token_id: str) -> Any:
        """Get current orderbook for a token (dict or OrderBookSummary)."""
        client = self._get_client()
        return await self._retry(client.get_order_book, token_id)

    @staticmethod
    def _read_value(obj: Any, key: str, default: Any = None) -> Any:
        """Read value from dict-like or object-like responses."""
        if isinstance(obj, dict):
            return obj.get(key, default)
        return getattr(obj, key, default)

    @staticmethod
    def _parse_level(level: Any) -> Optional[Dict[str, float]]:
        """Normalize one orderbook level to {'price': float, 'size': float}."""
        try:
            price = float(ClobApiClient._read_value(level, "price", 0))
            size = float(ClobApiClient._read_value(level, "size", 0))
            if price <= 0 or size <= 0:
                return None
            return {"price": price, "size": size}
        except (ValueError, TypeError):
            return None

    async def get_orderbook_depth(self, token_id: str) -> Dict:
        """Get orderbook and return raw depth data.

        Returns dict with 'bids' and 'asks' lists, each containing
        {'price': float, 'size': float} entries sorted best-first.
        """
        raw = await self.get_orderbook(token_id)

        def parse_levels(levels: Any) -> List[Dict[str, float]]:
            parsed = []
            if isinstance(levels, list):
                for level in levels:
                    normalized = self._parse_level(level)
                    if normalized:
                        parsed.append(normalized)
            return parsed

        return {
            # Normalize to market-standard ordering:
            # bids high->low (best bid first), asks low->high (best ask first)
            "bids": sorted(
                parse_levels(self._read_value(raw, "bids", [])),
                key=lambda x: x["price"],
                reverse=True,
            ),
            "asks": sorted(
                parse_levels(self._read_value(raw, "asks", [])),
                key=lambda x: x["price"],
            ),
            "token_id": token_id,
        }

    async def get_price(self, token_id: str) -> Dict:
        """Get current price for a token."""
        client = self._get_client()
        return await self._retry(client.get_price, token_id)

    async def get_midpoint(self, token_id: str) -> float:
        """Get midpoint price for a token."""
        client = self._get_client()
        result = await self._retry(client.get_midpoint, token_id)
        return float(result.get("mid", 0))

    async def get_open_orders(self) -> List[Dict]:
        """Get all open orders."""
        client = self._get_client()
        return await self._retry(client.get_orders)

    async def get_trades(self) -> List[Dict]:
        """Get trade history."""
        client = self._get_client()
        return await self._retry(client.get_trades)

    async def create_and_post_order(
        self,
        token_id: str,
        price: float,
        size: float,
        side: str = "BUY",
        order_type: str = "GTC",
    ) -> Dict:
        """Create and submit an order. Returns order response with orderID.

        Supported order_type values: GTC, GTD, FOK, FAK.
        FAK is not natively supported by py_clob_client and falls back to FOK.
        """
        if self._settings.dry_run:
            log.info(
                "dry_run_order",
                token_id=token_id[:16] + "...",
                price=price,
                size=size,
                side=side,
                order_type=order_type,
            )
            return {
                "orderID": f"dry_run_{token_id[:8]}",
                "status": "DRY_RUN",
                "price": price,
                "size": size,
                "side": side,
                "order_type": order_type,
            }

        try:
            from py_clob_client.clob_types import OrderArgs
            from py_clob_client.order_builder.constants import BUY, SELL

            client = self._get_client()
            market = await self.get_market(token_id)

            order_side = BUY if side.upper() == "BUY" else SELL
            ot = self._resolve_order_type(order_type)

            order_args = OrderArgs(
                token_id=token_id,
                price=price,
                size=size,
                side=order_side,
                fee_rate_bps=0,
                nonce=0,
                expiration=0,
            )

            if market.get("neg_risk") is not None:
                order_args.neg_risk = market["neg_risk"]

            loop = asyncio.get_running_loop()
            def _post_order():
                # py-clob-client expects orderType on post_order, not create_and_post_order.
                built = client.create_order(order_args)
                return client.post_order(built, orderType=ot)

            response = await loop.run_in_executor(
                None,
                _post_order,
            )

            log.info(
                "order_placed",
                order_id=response.get("orderID", ""),
                token_id=token_id[:16] + "...",
                price=price,
                size=size,
                side=side,
                order_type=order_type,
            )
            return response

        except Exception as e:
            log.error(
                "order_failed",
                error=str(e),
                token_id=token_id[:16],
                order_type=order_type,
            )
            raise

    async def cancel_order(self, order_id: str) -> Dict:
        """Cancel an open order."""
        if self._settings.dry_run:
            log.info("dry_run_cancel", order_id=order_id)
            return {"status": "DRY_RUN_CANCELLED"}

        client = self._get_client()
        return await self._retry(client.cancel, order_id)

    async def cancel_all_orders(self) -> Dict:
        """Cancel all open orders."""
        if self._settings.dry_run:
            log.info("dry_run_cancel_all")
            return {"status": "DRY_RUN_CANCELLED_ALL"}

        client = self._get_client()
        return await self._retry(client.cancel_all)
