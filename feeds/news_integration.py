"""
News and external data integration for the BTC scalping strategy.
"""

import asyncio
import aiohttp
import time
from typing import Dict, List, Optional, Tuple
from dataclasses import dataclass
from datetime import datetime
import json
from config.settings import NewsConfig


@dataclass
class NewsEvent:
    """Represents a news event with impact assessment."""
    title: str
    content: str
    timestamp: float
    source: str
    sentiment_score: float  # -1.0 to 1.0, negative = bearish, positive = bullish
    relevance_score: float  # 0.0 to 1.0, how relevant to BTC
    category: str  # "macro", "crypto", "regulation", "technology", etc.


class NewsFeedManager:
    """Manages multiple news feeds and sentiment analysis."""
    
    def __init__(self, config: NewsConfig):
        self.config = config
        self.news_events = []  # Store recent news events
        self.sentiment_history = []  # Track sentiment over time
        self.fear_greed_index = 50  # Neutral by default
        self.last_news_fetch = 0
        self.news_poll_interval = config.news_poll_interval
        self.lunarcrush_api_key = config.lunarcrush_api_key
        self.lunarcrush_base_url = config.lunarcrush_base_url
        
    async def fetch_news_sentiment(self) -> List[NewsEvent]:
        """Fetch news and sentiment data from various sources."""
        events = []
        
        if self.config.enabled:
            # Fetch from free-crypto-news.com if available
            try:
                events.extend(await self._fetch_free_crypto_news())
            except Exception as e:
                print(f"Error fetching free crypto news: {e}")
                
            # Fetch from LunarCrush if API key is available
            if self.lunarcrush_api_key:
                try:
                    events.extend(await self._fetch_lunar_crush_data())
                except Exception as e:
                    print(f"Error fetching LunarCrush data: {e}")
                    
            # Fetch Fear & Greed Index
            try:
                await self._fetch_fear_greed_index()
            except Exception as e:
                print(f"Error fetching Fear & Greed index: {e}")
        
        return events
    
    async def _fetch_free_crypto_news(self) -> List[NewsEvent]:
        """Fetch news from free-crypto-news.com."""
        events = []
        if not self.config.news_sse_url:
            return events
            
        try:
            # This would typically be an SSE connection, but for simplicity:
            # We'll simulate fetching recent news
            # In a real implementation, this would connect to the SSE stream
            # and process incoming news events
            
            # For now, return empty list - this would connect to actual news feed
            return events
        except Exception as e:
            print(f"Error fetching free crypto news: {e}")
            return events
    
    async def _fetch_lunar_crush_data(self) -> List[NewsEvent]:
        """Fetch data from LunarCrush API."""
        events = []
        if not self.lunarcrush_api_key:
            return events
            
        headers = {
            'Authorization': f'Bearer {self.lunarcrush_api_key}',
        }
        
        try:
            async with aiohttp.ClientSession() as session:
                # Fetch sentiment data for Bitcoin
                params = {
                    'symbol': 'BTC',
                    'type': 'asset'
                }
                
                async with session.get(
                    f"{self.lunarcrush_base_url}/assets",
                    headers=headers,
                    params=params
                ) as response:
                    if response.status == 200:
                        data = await response.json()
                        
                        if 'data' in data and len(data['data']) > 0:
                            asset_data = data['data'][0]
                            
                            # Create a news event based on sentiment data
                            sentiment_score = asset_data.get('vaderSentiment', 0.0)
                            buzz = asset_data.get('buzz', 0.0)
                            
                            event = NewsEvent(
                                title=f"LunarCrush BTC Sentiment: {sentiment_score:.2f}",
                                content=f"Sentiment: {sentiment_score}, Buzz: {buzz}",
                                timestamp=time.time(),
                                source="LunarCrush",
                                sentiment_score=sentiment_score,
                                relevance_score=min(buzz / 100.0, 1.0),  # Normalize buzz to 0-1
                                category="crypto"
                            )
                            events.append(event)
                            
        except Exception as e:
            print(f"Error fetching LunarCrush data: {e}")
            
        return events
    
    async def _fetch_fear_greed_index(self):
        """Fetch the current Fear & Greed Index."""
        try:
            # This is a placeholder - in reality, you'd fetch from the actual API
            # For now, we'll simulate with a neutral value
            # In production, you'd fetch from https://alternative.me/crypto/fear-and-greed-index/
            self.fear_greed_index = 50  # Would come from API in real implementation
        except Exception as e:
            print(f"Error fetching Fear & Greed index: {e}")
    
    def get_current_sentiment_impact(self) -> Dict[str, float]:
        """Get the current sentiment impact on trading decisions."""
        if not self.sentiment_history:
            return {
                'overall_sentiment': 0.0,
                'sentiment_strength': 0.0,
                'trend': 'neutral',
                'news_impact': 0.0
            }
        
        # Calculate recent sentiment average
        recent_events = [e for e in self.news_events if time.time() - e.timestamp < 300]  # Last 5 minutes
        
        if not recent_events:
            return {
                'overall_sentiment': 0.0,
                'sentiment_strength': 0.0,
                'trend': 'neutral',
                'news_impact': 0.0
            }
        
        avg_sentiment = sum(e.sentiment_score * e.relevance_score for e in recent_events) / len(recent_events)
        avg_relevance = sum(e.relevance_score for e in recent_events) / len(recent_events)
        
        # Determine trend based on recent sentiment
        trend = 'neutral'
        if avg_sentiment > 0.1:
            trend = 'bullish'
        elif avg_sentiment < -0.1:
            trend = 'bearish'
        
        # Impact is a combination of sentiment strength and relevance
        impact = avg_sentiment * avg_relevance
        
        return {
            'overall_sentiment': avg_sentiment,
            'sentiment_strength': abs(avg_sentiment),
            'trend': trend,
            'news_impact': impact
        }
    
    def update_news_events(self, new_events: List[NewsEvent]):
        """Update the news events list with new events."""
        current_time = time.time()
        
        # Add new events
        self.news_events.extend(new_events)
        
        # Keep only recent events (last hour)
        self.news_events = [
            e for e in self.news_events 
            if current_time - e.timestamp < 3600  # Last hour
        ]
        
        # Update sentiment history
        for event in new_events:
            self.sentiment_history.append({
                'timestamp': event.timestamp,
                'sentiment': event.sentiment_score,
                'relevance': event.relevance_score
            })
        
        # Keep only recent sentiment history (last hour)
        self.sentiment_history = [
            s for s in self.sentiment_history
            if current_time - s['timestamp'] < 3600
        ]


class ExternalDataIntegrator:
    """Integrates external data sources (news, sentiment, etc.) with trading strategy."""
    
    def __init__(self, news_config: NewsConfig):
        self.news_manager = NewsFeedManager(news_config)
        self.last_update_time = 0
        self.update_interval = 60  # Update every minute
        
    async def get_external_signals(self) -> Dict[str, float]:
        """Get external data signals for trading decisions."""
        current_time = time.time()
        
        # Update news data periodically
        if current_time - self.last_update_time > self.update_interval:
            try:
                new_events = await self.news_manager.fetch_news_sentiment()
                self.news_manager.update_news_events(new_events)
                self.last_update_time = current_time
            except Exception as e:
                print(f"Error updating news data: {e}")
        
        # Get current sentiment impact
        sentiment_impact = self.news_manager.get_current_sentiment_impact()
        
        # Convert sentiment to up/down probabilities
        # Positive sentiment increases UP probability
        # Negative sentiment increases DOWN probability
        base_prob = 0.5
        sentiment_adjustment = sentiment_impact['news_impact'] * 0.2  # Limit impact to ±20%
        
        up_probability = max(0.1, min(0.9, base_prob + sentiment_adjustment))
        down_probability = 1.0 - up_probability
        
        return {
            'up_probability': up_probability,
            'down_probability': down_probability,
            'sentiment_score': sentiment_impact['overall_sentiment'],
            'sentiment_strength': sentiment_impact['sentiment_strength'],
            'trend': sentiment_impact['trend'],
            'news_impact': sentiment_impact['news_impact']
        }
    
    def get_fear_greed_impact(self) -> float:
        """Get Fear & Greed Index impact on trading decisions."""
        # Extreme fear (-2) or extreme greed (+2) can impact trading
        # Scale to -1 to 1 range where:
        # -1 = extreme fear (bullish contrarian signal)
        # +1 = extreme greed (bearish contrarian signal)
        
        fg_normalized = (self.news_manager.fear_greed_index - 50) / 50  # -1 to 1
        
        # Invert since contrarian signals: extreme fear = buy, extreme greed = sell
        return -fg_normalized