"""
LunarCrush social sentiment feed for Bitcoin.
Polls LunarCrush REST API for social metrics: Galaxy Score, sentiment, social volume.
Detects social volume spikes as leading indicators of price moves.
"""

import asyncio
import time
from collections import deque
from typing import Callable, Optional
import aiohttp
import orjson
from config.settings import NewsConfig
from utils.logger import get_logger
from utils.http_client import create_tcp_connector

log = get_logger("lunarcrush")


class LunarCrushFeed:
    """LunarCrush social sentiment polling for BTC.

    Provides:
    - Galaxy Score (0-100 social health metric)
    - Social sentiment (bullish/bearish ratio)
    - Social volume tracking with spike detection
    - AltRank (social vs market cap rank)
    """

    def __init__(self, config: NewsConfig):
        self._config = config
        self._running = False
        self._session: Optional[aiohttp.ClientSession] = None
        self._on_sentiment_update: Optional[Callable] = None
        self._on_volume_spike: Optional[Callable] = None

        # State
        self.sentiment: float = 0.0         # -1.0 to +1.0
        self.galaxy_score: float = 50.0     # 0-100
        self.social_volume: float = 0.0     # Current social mentions
        self.social_volume_spike: bool = False
        self.alt_rank: int = 0
        self.last_update: float = 0.0

        # History for spike detection
        self._volume_history: deque = deque(maxlen=60)  # Last 60 polls (~1 hour)
        self._avg_volume: float = 0.0

    def on_sentiment_update(self, callback: Callable):
        """Callback on each sentiment poll.
        Signature: callback(sentiment: float, galaxy_score: float, spike: bool)
        """
        self._on_sentiment_update = callback

    def on_volume_spike(self, callback: Callable):
        """Callback when social volume spike detected.
        Signature: callback(volume: float, avg_volume: float, ratio: float)
        """
        self._on_volume_spike = callback

    async def _ensure_session(self):
        if self._session is None or self._session.closed:
            connector = create_tcp_connector()

            headers = {}
            if self._config.lunarcrush_api_key:
                headers["Authorization"] = f"Bearer {self._config.lunarcrush_api_key}"

            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=30, connect=10),
                headers=headers,
            )

    async def connect(self):
        """Start polling LunarCrush."""
        if not self._config.lunarcrush_api_key:
            log.info("lunarcrush_disabled", reason="no_api_key")
            # Run without API key - use public endpoints only
        self._running = True
        log.info("lunarcrush_started", interval=self._config.lunarcrush_poll_interval)

        while self._running:
            await self._poll_bitcoin_metrics()
            await asyncio.sleep(self._config.lunarcrush_poll_interval)

    async def stop(self):
        self._running = False
        if self._session and not self._session.closed:
            await self._session.close()

    async def _poll_bitcoin_metrics(self):
        """Fetch Bitcoin social metrics from LunarCrush."""
        await self._ensure_session()

        try:
            # Try public coins endpoint for BTC
            url = f"{self._config.lunarcrush_base_url}/coins/btc/v1"
            async with self._session.get(url) as resp:
                if resp.status == 200:
                    data = orjson.loads(await resp.read())
                    await self._process_metrics(data)
                elif resp.status == 401:
                    log.debug("lunarcrush_auth_needed", status=401)
                    # Try alternative public endpoint
                    await self._poll_public_fallback()
                elif resp.status == 429:
                    log.warning("lunarcrush_rate_limited")
                else:
                    log.debug("lunarcrush_error", status=resp.status)
        except Exception as e:
            log.debug("lunarcrush_poll_error", error=str(e))

    async def _poll_public_fallback(self):
        """Fallback to public LunarCrush endpoints (no auth)."""
        try:
            url = f"{self._config.lunarcrush_base_url}/coins/list/v2"
            params = {"sort": "galaxy_score", "limit": 10}
            async with self._session.get(url, params=params) as resp:
                if resp.status == 200:
                    data = orjson.loads(await resp.read())
                    coins = data.get("data", [])
                    for coin in coins:
                        if coin.get("symbol", "").upper() == "BTC":
                            await self._process_metrics(coin)
                            return
        except Exception as e:
            log.debug("lunarcrush_fallback_error", error=str(e))

    async def _process_metrics(self, data: dict):
        """Process LunarCrush metric response."""
        # Extract nested data if needed
        if "data" in data and isinstance(data["data"], dict):
            data = data["data"]

        # Galaxy Score (0-100)
        gs = data.get("galaxy_score") or data.get("gs")
        if gs is not None:
            self.galaxy_score = float(gs)

        # Social volume / interactions
        sv = (data.get("social_volume") or data.get("sv")
              or data.get("social_mentions") or data.get("sm") or 0)
        self.social_volume = float(sv)

        # AltRank
        ar = data.get("alt_rank") or data.get("acr") or 0
        self.alt_rank = int(ar)

        # Sentiment - various field names
        sent = data.get("sentiment") or data.get("average_sentiment")
        if sent is not None:
            # LunarCrush sentiment is typically 0-5 or percentage
            sent_val = float(sent)
            if sent_val > 1:
                # Scale 0-5 to -1..+1 (3 = neutral)
                self.sentiment = (sent_val - 3) / 2
            else:
                self.sentiment = sent_val
        else:
            # Calculate from bullish/bearish counts
            bullish = float(data.get("bullish_sentiment", data.get("sd", 0)) or 0)
            bearish = float(data.get("bearish_sentiment", 0) or 0)
            total = bullish + bearish
            if total > 0:
                self.sentiment = (bullish - bearish) / total

        self.sentiment = max(-1.0, min(1.0, self.sentiment))
        self.last_update = time.time()

        # Volume spike detection
        self._volume_history.append(self.social_volume)
        if len(self._volume_history) >= 5:
            self._avg_volume = sum(self._volume_history) / len(self._volume_history)
            if self._avg_volume > 0:
                ratio = self.social_volume / self._avg_volume
                old_spike = self.social_volume_spike
                self.social_volume_spike = ratio > 2.0  # 2x average = spike

                if self.social_volume_spike and not old_spike:
                    log.info(
                        "social_volume_spike",
                        volume=self.social_volume,
                        avg=self._avg_volume,
                        ratio=f"{ratio:.1f}x",
                    )
                    if self._on_volume_spike:
                        await self._on_volume_spike(
                            self.social_volume, self._avg_volume, ratio
                        )

        log.info(
            "lunarcrush_updated",
            sentiment=f"{self.sentiment:+.2f}",
            galaxy=f"{self.galaxy_score:.0f}",
            volume=self.social_volume,
            spike=self.social_volume_spike,
        )

        if self._on_sentiment_update:
            await self._on_sentiment_update(
                self.sentiment, self.galaxy_score, self.social_volume_spike
            )
