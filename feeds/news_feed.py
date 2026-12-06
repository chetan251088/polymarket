"""
Real-time crypto news feed via free-crypto-news SSE stream.
Provides BTC-relevant news headlines, sentiment scores, and Fear & Greed Index.
No API key required.
"""

import asyncio
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Callable, Optional, List
import aiohttp
import orjson
from config.settings import NewsConfig
from utils.logger import get_logger
from utils.http_client import create_tcp_connector

log = get_logger("news")

BTC_KEYWORDS = {
    "bitcoin", "btc", "btc/usd", "btcusd", "btc/usdt",
    "satoshi", "crypto market", "crypto crash", "crypto rally",
    "fed rate", "interest rate", "inflation", "cpi",
}


@dataclass
class NewsArticle:
    """A single news article."""
    title: str
    source: str
    url: str = ""
    sentiment: float = 0.0       # -1.0 (bearish) to +1.0 (bullish)
    relevance: float = 0.0       # 0-1 how relevant to BTC
    timestamp: float = 0.0
    is_breaking: bool = False


@dataclass
class SentimentState:
    """Aggregated sentiment from news and social feeds."""
    news_sentiment: float = 0.0      # -1.0 to +1.0 from news articles
    social_sentiment: float = 0.0    # -1.0 to +1.0 from LunarCrush
    fear_greed_index: int = 50       # 0-100 (0=Extreme Fear, 100=Extreme Greed)
    fear_greed_label: str = "Neutral"
    social_volume_spike: bool = False  # True if social volume is abnormally high
    is_high_volatility: bool = False   # Extreme Fear or Greed
    last_breaking_news: str = ""
    last_update: float = 0.0
    articles_1h: int = 0             # Articles in last hour

    @property
    def combined_sentiment(self) -> float:
        """Combined sentiment: weighted average of news and social."""
        if self.social_sentiment != 0:
            return self.news_sentiment * 0.6 + self.social_sentiment * 0.4
        return self.news_sentiment

    @property
    def direction_signal(self) -> int:
        """Convert sentiment to direction signal: +1, -1, or 0."""
        s = self.combined_sentiment
        if s > 0.3:
            return 1
        if s < -0.3:
            return -1
        return 0

    @property
    def confidence(self) -> float:
        """Confidence in sentiment direction (0-1)."""
        return min(abs(self.combined_sentiment), 1.0)


class NewsFeed:
    """Real-time crypto news via free-crypto-news SSE stream.

    Features:
    - SSE stream for real-time article updates
    - Periodic sentiment polling for BTC
    - Fear & Greed Index monitoring
    - Breaking news detection for sudden BTC-relevant events
    """

    def __init__(self, config: NewsConfig):
        self._config = config
        self._running = False
        self._session: Optional[aiohttp.ClientSession] = None
        self._articles: deque = deque(maxlen=200)
        self.state = SentimentState()
        self._on_breaking_news: Optional[Callable] = None
        self._on_sentiment_change: Optional[Callable] = None

    def on_breaking_news(self, callback: Callable):
        """Callback when high-impact BTC news detected.
        Signature: callback(article: NewsArticle)
        """
        self._on_breaking_news = callback

    def on_sentiment_change(self, callback: Callable):
        """Callback when sentiment changes significantly.
        Signature: callback(state: SentimentState)
        """
        self._on_sentiment_change = callback

    async def _ensure_session(self):
        if self._session is None or self._session.closed:
            connector = create_tcp_connector()

            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=30, connect=10),
            )

    async def connect(self):
        """Start all news feed tasks."""
        self._running = True
        log.info("news_feed_starting")
        await asyncio.gather(
            self._run_sse_stream(),
            self._poll_sentiment(),
            self._poll_fear_greed(),
            return_exceptions=True,
        )

    async def stop(self):
        self._running = False
        if self._session and not self._session.closed:
            await self._session.close()

    async def _run_sse_stream(self):
        """Connect to free-crypto-news SSE stream for real-time articles."""
        reconnect_delay = 2.0
        while self._running:
            try:
                await self._ensure_session()
                async with self._session.get(
                    self._config.news_sse_url,
                    headers={"Accept": "text/event-stream"},
                    timeout=aiohttp.ClientTimeout(total=0),  # No timeout for SSE
                ) as resp:
                    reconnect_delay = 2.0
                    log.info("news_sse_connected")

                    buffer = ""
                    async for chunk in resp.content.iter_any():
                        if not self._running:
                            break
                        buffer += chunk.decode("utf-8", errors="ignore")

                        while "\n\n" in buffer:
                            event_str, buffer = buffer.split("\n\n", 1)
                            await self._process_sse_event(event_str)

            except asyncio.CancelledError:
                break
            except Exception as e:
                log.warning("news_sse_error", error=str(e))

            if self._running:
                await asyncio.sleep(reconnect_delay)
                reconnect_delay = min(reconnect_delay * 2, 60.0)

    async def _process_sse_event(self, event_str: str):
        """Parse and process an SSE event."""
        data_lines = []
        for line in event_str.strip().split("\n"):
            if line.startswith("data:"):
                data_lines.append(line[5:].strip())

        if not data_lines:
            return

        try:
            raw = " ".join(data_lines)
            data = orjson.loads(raw)
        except (orjson.JSONDecodeError, ValueError):
            return

        title = data.get("title", "") or ""
        source = data.get("source", "") or ""
        url = data.get("url", "") or ""
        sentiment_raw = data.get("sentiment", 0)

        # Calculate BTC relevance
        title_lower = title.lower()
        relevance = self._calculate_relevance(title_lower)

        if relevance < 0.3:
            return  # Skip non-BTC articles

        # Normalize sentiment to -1..+1
        sentiment = 0.0
        if isinstance(sentiment_raw, (int, float)):
            sentiment = max(-1.0, min(1.0, float(sentiment_raw)))
        elif isinstance(sentiment_raw, str):
            sentiment_map = {"positive": 0.5, "negative": -0.5, "neutral": 0.0,
                             "bullish": 0.7, "bearish": -0.7}
            sentiment = sentiment_map.get(sentiment_raw.lower(), 0.0)

        article = NewsArticle(
            title=title,
            source=source,
            url=url,
            sentiment=sentiment,
            relevance=relevance,
            timestamp=time.time(),
            is_breaking=relevance > 0.7 and abs(sentiment) > 0.5,
        )

        self._articles.append(article)
        self._update_rolling_sentiment()

        if article.is_breaking:
            log.info("breaking_btc_news", title=title[:80], sentiment=sentiment)
            self.state.last_breaking_news = title
            if self._on_breaking_news:
                await self._on_breaking_news(article)

    def _calculate_relevance(self, title_lower: str) -> float:
        """Calculate how relevant an article is to BTC trading."""
        score = 0.0
        matches = sum(1 for kw in BTC_KEYWORDS if kw in title_lower)
        if matches > 0:
            score = min(0.3 + matches * 0.2, 1.0)

        # Boost for high-impact words
        impact_words = ["crash", "surge", "plunge", "soar", "dump", "pump",
                        "halt", "ban", "hack", "exploit", "breaking"]
        if any(w in title_lower for w in impact_words):
            score = min(score + 0.3, 1.0)

        return score

    def _update_rolling_sentiment(self):
        """Update rolling sentiment from recent articles."""
        now = time.time()
        recent = [a for a in self._articles if now - a.timestamp < 300]  # Last 5 min
        hour_articles = [a for a in self._articles if now - a.timestamp < 3600]

        if recent:
            # Weighted average: more recent articles weight more
            total_weight = 0.0
            weighted_sum = 0.0
            for a in recent:
                age = now - a.timestamp
                weight = a.relevance * max(0.1, 1.0 - age / 300)
                weighted_sum += a.sentiment * weight
                total_weight += weight

            if total_weight > 0:
                old_sentiment = self.state.news_sentiment
                self.state.news_sentiment = weighted_sum / total_weight
                self.state.last_update = now
                self.state.articles_1h = len(hour_articles)

                # Notify on significant change
                if abs(self.state.news_sentiment - old_sentiment) > 0.15:
                    if self._on_sentiment_change:
                        asyncio.create_task(self._on_sentiment_change(self.state))

    async def _poll_sentiment(self):
        """Poll sentiment endpoint periodically."""
        while self._running:
            try:
                await self._ensure_session()
                url = f"{self._config.news_sentiment_url}?asset=BTC"
                async with self._session.get(url) as resp:
                    if resp.status == 200:
                        data = orjson.loads(await resp.read())
                        sentiment = data.get("sentiment", 0)
                        if isinstance(sentiment, (int, float)):
                            # Blend with existing rolling sentiment
                            api_sent = max(-1.0, min(1.0, float(sentiment)))
                            self.state.news_sentiment = (
                                self.state.news_sentiment * 0.7 + api_sent * 0.3
                            )
            except Exception as e:
                log.debug("sentiment_poll_error", error=str(e))

            await asyncio.sleep(self._config.news_poll_interval)

    async def _poll_fear_greed(self):
        """Poll Fear & Greed Index periodically."""
        while self._running:
            try:
                await self._ensure_session()
                async with self._session.get(self._config.news_fear_greed_url) as resp:
                    if resp.status == 200:
                        data = orjson.loads(await resp.read())
                        index = data.get("value", data.get("index", 50))
                        label = data.get("label", data.get("classification", "Neutral"))

                        self.state.fear_greed_index = int(index)
                        self.state.fear_greed_label = str(label)
                        self.state.is_high_volatility = (
                            int(index) <= self._config.fear_greed_extreme_low
                            or int(index) >= self._config.fear_greed_extreme_high
                        )

                        log.info(
                            "fear_greed_updated",
                            index=self.state.fear_greed_index,
                            label=self.state.fear_greed_label,
                            high_vol=self.state.is_high_volatility,
                        )
            except Exception as e:
                log.debug("fear_greed_poll_error", error=str(e))

            await asyncio.sleep(self._config.fear_greed_poll_interval)

    def get_recent_articles(self, count: int = 10) -> List[NewsArticle]:
        """Get most recent BTC-relevant articles."""
        return list(self._articles)[-count:]
