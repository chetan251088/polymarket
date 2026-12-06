"""
Gamma API client for market discovery.
No authentication required - used to find active BTC Up/Down 5-minute markets.
"""

import asyncio
import aiohttp
import orjson
import re
from typing import List, Dict, Optional
from config.settings import PolymarketConfig
from utils.logger import get_logger
from utils.http_client import create_tcp_connector

log = get_logger("gamma")


class GammaApiClient:
    """Async client for Polymarket Gamma API - market discovery."""

    def __init__(self, config: PolymarketConfig):
        self._base_url = config.gamma_url
        self._session: Optional[aiohttp.ClientSession] = None

    async def _ensure_session(self):
        if self._session is None or self._session.closed:
            connector = create_tcp_connector()

            self._session = aiohttp.ClientSession(
                connector=connector,
                json_serialize=lambda x: orjson.dumps(x).decode(),
                timeout=aiohttp.ClientTimeout(total=30, connect=10),
            )

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    async def _get(self, path: str, params: Optional[Dict] = None):
        """Execute GET request with retry for DNS initialization.

        Retries with exponential backoff to handle Windows aiodns initialization
        delays during bot startup.
        """
        max_retries = 3
        backoff_base = 0.5

        for attempt in range(max_retries):
            try:
                await self._ensure_session()
                url = f"{self._base_url}{path}"

                async with self._session.get(url, params=params) as resp:
                    if resp.status != 200:
                        log.warning("gamma_api_error", status=resp.status, path=path, attempt=attempt + 1)
                        if attempt < max_retries - 1:
                            await asyncio.sleep(backoff_base * (2 ** attempt))
                            continue
                        resp.raise_for_status()

                    data = await resp.read()
                    return orjson.loads(data)

            except aiohttp.ClientError as e:
                # DNS or connection errors - retry with backoff
                if attempt < max_retries - 1:
                    delay = backoff_base * (2 ** attempt)
                    log.warning("gamma_request_retry", error=str(e), path=path,
                              attempt=attempt + 1, retry_in=f"{delay}s")
                    await asyncio.sleep(delay)
                else:
                    log.error("gamma_request_failed", error=str(e), path=path, attempts=max_retries)
                    raise
            except Exception as e:
                log.error("gamma_unexpected_error", error=str(e), path=path)
                raise

        # Should not reach here, but return empty result as fallback
        return []

    async def get_events(
        self,
        active: bool = True,
        closed: bool = False,
        limit: int = 100,
        offset: int = 0,
        tag: str = "",
    ) -> List[Dict]:
        """Fetch events from Gamma API."""
        params = {
            "active": str(active).lower(),
            "closed": str(closed).lower(),
            "limit": limit,
            "offset": offset,
        }
        if tag:
            params["tag"] = tag
        return await self._get("/events", params)

    async def get_markets(
        self,
        active: bool = True,
        closed: bool = False,
        limit: int = 100,
    ) -> List[Dict]:
        """Fetch markets from Gamma API."""
        params = {
            "active": str(active).lower(),
            "closed": str(closed).lower(),
            "limit": limit,
        }
        return await self._get("/markets", params)

    async def get_event_by_slug(self, slug: str) -> Optional[Dict]:
        """Fetch a specific event by its slug."""
        try:
            return await self._get(f"/events/slug/{slug}")
        except Exception as e:
            log.debug("slug_fetch_failed", slug=slug, error=str(e))
            return None

    async def find_btc_5min_markets(self) -> List[Dict]:
        """Find active BTC Up/Down 5-minute prediction markets.

        These markets:
        - Have titles like "Bitcoin Up or Down? 5:05AM-5:10AM ET"
        - Resolve based on Chainlink BTC/USD data
        - Each covers a discrete 5-minute window
        - New markets are created continuously every 5 minutes

        Returns list of market dicts with standardized fields.
        """
        all_events = []
        offset = 0
        limit = 100

        while True:
            events = await self.get_events(
                active=True, closed=False, limit=limit, offset=offset
            )
            if not events:
                break
            all_events.extend(events)
            if len(events) < limit:
                break
            offset += limit

        btc_5min_markets = []

        # Keywords for BTC 5-min markets specifically
        btc_keywords = ["bitcoin", "btc"]
        time_keywords = ["5 min", "5-min", "5min", "five min"]
        direction_keywords = ["up or down", "up/down", "higher or lower"]

        for event in all_events:
            title = (event.get("title", "") or "").lower()
            slug = (event.get("slug", "") or "").lower()
            description = (event.get("description", "") or "").lower()
            combined = title + " " + description + " " + slug

            # Check: is this a BTC 5-minute direction market?
            is_btc = any(kw in combined for kw in btc_keywords)
            # Match exact 5m token (e.g. "btc-updown-5m-..."), but not "15m".
            has_exact_5m = re.search(r"(?<!\d)5m(?!\d)", slug) is not None
            is_5min = any(kw in combined for kw in time_keywords) or has_exact_5m
            is_direction = any(kw in combined for kw in direction_keywords)

            # Strict slug pattern: btc-updown-5m-{unix_timestamp}
            is_slug_match = re.search(r"btc-updown-5m-\d{10,13}$", slug) is not None

            if is_btc and (is_5min or is_slug_match) and is_direction:
                markets = event.get("markets", [])
                for market in markets:
                    if not market.get("active") or market.get("closed"):
                        continue

                    # Parse outcome prices
                    up_price = 0.5
                    down_price = 0.5
                    try:
                        prices_str = market.get("outcomePrices", "")
                        if isinstance(prices_str, str) and prices_str:
                            prices = orjson.loads(prices_str)
                            if len(prices) >= 2:
                                up_price = float(prices[0])
                                down_price = float(prices[1])
                        elif isinstance(prices_str, list) and len(prices_str) >= 2:
                            up_price = float(prices_str[0])
                            down_price = float(prices_str[1])
                    except Exception:
                        pass

                    # Parse outcomes to identify Up/Down tokens
                    outcomes = market.get("outcomes", "")
                    if isinstance(outcomes, str):
                        try:
                            outcomes = orjson.loads(outcomes)
                        except Exception:
                            outcomes = []

                    token_ids = market.get("clobTokenIds", ["", ""])
                    if isinstance(token_ids, str):
                        try:
                            token_ids = orjson.loads(token_ids)
                        except Exception:
                            token_ids = ["", ""]

                    # Determine which token is Up and which is Down
                    up_token_id = ""
                    down_token_id = ""
                    if isinstance(outcomes, list) and len(outcomes) >= 2:
                        for i, outcome in enumerate(outcomes):
                            outcome_lower = str(outcome).lower()
                            if "up" in outcome_lower or "yes" in outcome_lower:
                                up_token_id = token_ids[i] if i < len(token_ids) else ""
                            elif "down" in outcome_lower or "no" in outcome_lower:
                                down_token_id = token_ids[i] if i < len(token_ids) else ""
                    if not up_token_id and len(token_ids) > 0:
                        up_token_id = token_ids[0]
                    if not down_token_id and len(token_ids) > 1:
                        down_token_id = token_ids[1]

                    btc_5min_markets.append({
                        "event_id": event.get("id", ""),
                        "event_title": event.get("title", ""),
                        "event_slug": event.get("slug", ""),
                        "market_id": market.get("id", ""),
                        "condition_id": market.get("conditionId", ""),
                        "question": market.get("question", ""),
                        "outcomes": outcomes,
                        "up_token_id": up_token_id,
                        "down_token_id": down_token_id,
                        "up_price": up_price,
                        "down_price": down_price,
                        "volume_24h": float(market.get("volume24hr", 0) or 0),
                        "liquidity": float(market.get("liquidityClob", 0) or 0),
                        "end_date": market.get("endDate", ""),
                        "start_date": market.get("startDate", ""),
                        "description": market.get("description", ""),
                        "neg_risk": market.get("negRisk"),
                    })

        log.info("btc_5min_markets_found", count=len(btc_5min_markets))
        return btc_5min_markets

    # Keep backward compatibility
    async def find_btc_markets(self) -> List[Dict]:
        """Alias for find_btc_5min_markets."""
        return await self.find_btc_5min_markets()

    async def get_sports(self) -> List[Dict]:
        """Get supported sports leagues."""
        return await self._get("/sports")
