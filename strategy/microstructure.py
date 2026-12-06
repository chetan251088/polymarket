"""
Market microstructure analysis tools for the BTC scalping strategy.
"""

import time
from collections import deque, defaultdict
from typing import Dict, List, Tuple, Optional
from dataclasses import dataclass
import statistics


@dataclass
class OrderBookSnapshot:
    """Represents a snapshot of the order book."""
    timestamp: float
    bids: List[Tuple[float, float]]  # (price, quantity)
    asks: List[Tuple[float, float]]  # (price, quantity)
    mid_price: float
    spread: float
    bid_volume: float
    ask_volume: float


class OrderBookAnalyzer:
    """Analyzes order book dynamics to detect liquidity patterns."""
    
    def __init__(self, lookback_period: int = 100):
        self.snapshots = deque(maxlen=lookback_period)
        self.lookback_period = lookback_period
    
    def add_snapshot(self, snapshot: OrderBookSnapshot):
        """Add a new order book snapshot."""
        self.snapshots.append(snapshot)
    
    def detect_liquidity_imbalance(self) -> float:
        """Detect if there's an imbalance between bid and ask liquidity.
        
        Returns positive values if ask liquidity exceeds bid liquidity (bearish),
        negative values if bid liquidity exceeds ask liquidity (bullish).
        """
        if not self.snapshots:
            return 0.0
        
        recent_snapshots = list(self.snapshots)[-10:]  # Look at last 10 snapshots
        if not recent_snapshots:
            return 0.0
        
        avg_bid_vol = statistics.mean([s.bid_volume for s in recent_snapshots])
        avg_ask_vol = statistics.mean([s.ask_volume for s in recent_snapshots])
        
        if avg_bid_vol + avg_ask_vol == 0:
            return 0.0
        
        # Return imbalance ratio: positive = more ask liquidity (negative pressure)
        return (avg_ask_vol - avg_bid_vol) / (avg_bid_vol + avg_ask_vol)
    
    def detect_hidden_liquidity(self) -> Dict[str, float]:
        """Detect signs of hidden liquidity (large orders split into smaller ones)."""
        if len(self.snapshots) < 2:
            return {}
        
        # Look for patterns where volume at specific price levels changes rapidly
        # This is a simplified implementation
        recent_changes = []
        for i in range(1, len(self.snapshots)):
            prev_snap = self.snapshots[i-1]
            curr_snap = self.snapshots[i]
            
            # Calculate change in total volume
            prev_total_vol = prev_snap.bid_volume + prev_snap.ask_volume
            curr_total_vol = curr_snap.bid_volume + curr_snap.ask_volume
            if prev_total_vol > 0:
                vol_change = (curr_total_vol - prev_total_vol) / prev_total_vol
                recent_changes.append(vol_change)
        
        if not recent_changes:
            return {}
        
        # Return statistics about volume changes
        return {
            'volatility': statistics.stdev(recent_changes) if len(recent_changes) > 1 else 0,
            'avg_change': statistics.mean(recent_changes),
            'recent_increase': recent_changes[-1] if recent_changes else 0
        }


class SpreadTracker:
    """Tracks bid-ask spread dynamics."""
    
    def __init__(self, lookback_period: int = 50):
        self.spreads = deque(maxlen=lookback_period)
        self.mid_prices = deque(maxlen=lookback_period)
        self.lookback_period = lookback_period
    
    def add_data_point(self, spread: float, mid_price: float):
        """Add a new spread and mid-price data point."""
        self.spreads.append(spread)
        self.mid_prices.append(mid_price)
    
    def is_spread_widening(self) -> bool:
        """Check if the spread is widening significantly."""
        if len(self.spreads) < 5:
            return False
        
        recent_avg = statistics.mean(list(self.spreads)[-5:])
        previous_avg = statistics.mean(list(self.spreads)[-10:-5])
        
        # Consider it widening if recent average is 50% higher than previous
        return recent_avg > previous_avg * 1.5 and recent_avg > 0.01  # At least 1% spread
    
    def get_average_spread(self) -> float:
        """Get the average spread over the lookback period."""
        return statistics.mean(self.spreads) if self.spreads else 0.0
    
    def get_spread_volatility(self) -> float:
        """Get the volatility of the spread."""
        if len(self.spreads) < 2:
            return 0.0
        return statistics.stdev(self.spreads)
    
    def spread_normalized_by_price(self) -> float:
        """Get spread normalized by the current price (as percentage)."""
        if not self.spreads or not self.mid_prices:
            return 0.0
        avg_spread = statistics.mean(self.spreads)
        avg_price = statistics.mean(self.mid_prices)
        return (avg_spread / avg_price) * 100 if avg_price > 0 else 0.0


class VolumeProfileAnalyzer:
    """Analyzes volume distribution across price levels."""
    
    def __init__(self, lookback_period: int = 200):
        self.volume_data = deque(maxlen=lookback_period)
        self.lookback_period = lookback_period
    
    def add_volume_data(self, price: float, volume: float, timestamp: float = None):
        """Add volume data point."""
        if timestamp is None:
            timestamp = time.time()
        self.volume_data.append({
            'price': price,
            'volume': volume,
            'timestamp': timestamp
        })
    
    def detect_volume_clusters(self) -> List[Dict]:
        """Detect clusters of high volume at specific price levels."""
        if len(self.volume_data) < 10:
            return []
        
        # Group volume by price levels (rounded to nearest 0.01)
        volume_by_price = defaultdict(float)
        for data_point in self.volume_data:
            price_level = round(data_point['price'], 2)
            volume_by_price[price_level] += data_point['volume']
        
        # Find price levels with above-average volume
        volumes = list(volume_by_price.values())
        if not volumes:
            return []
        
        avg_volume = statistics.mean(volumes)
        std_dev = statistics.stdev(volumes) if len(volumes) > 1 else 0
        
        # Return price levels with significantly above-average volume
        significant_levels = []
        for price, volume in volume_by_price.items():
            if volume > avg_volume + std_dev:  # Above 1 std dev
                significant_levels.append({
                    'price': price,
                    'volume': volume,
                    'strength': (volume - avg_volume) / (std_dev if std_dev > 0 else 1)
                })
        
        # Sort by strength
        significant_levels.sort(key=lambda x: x['strength'], reverse=True)
        return significant_levels[:5]  # Top 5 levels
    
    def get_volume_trend(self) -> str:
        """Get the trend of volume over time."""
        if len(self.volume_data) < 5:
            return "unknown"
        
        recent_volumes = [d['volume'] for d in list(self.volume_data)[-5:]]
        earlier_volumes = [d['volume'] for d in list(self.volume_data)[-10:-5]]
        
        if not earlier_volumes:
            return "unknown"
        
        recent_avg = statistics.mean(recent_volumes)
        earlier_avg = statistics.mean(earlier_volumes)
        
        if recent_avg > earlier_avg * 1.3:  # 30% increase
            return "increasing"
        elif recent_avg < earlier_avg * 0.7:  # 30% decrease
            return "decreasing"
        else:
            return "stable"


class MicrostructureFeatures:
    """Aggregates all microstructure features for trading decisions."""
    
    def __init__(self):
        self.order_book_analyzer = OrderBookAnalyzer()
        self.spread_tracker = SpreadTracker()
        self.volume_analyzer = VolumeProfileAnalyzer()
    
    def get_microstructure_signals(self) -> Dict[str, float]:
        """Get all microstructure-based trading signals."""
        return {
            'liquidity_imbalance': self.order_book_analyzer.detect_liquidity_imbalance(),
            'hidden_liquidity_volatility': self.order_book_analyzer.detect_hidden_liquidity().get('volatility', 0),
            'spread_widening': 1.0 if self.spread_tracker.is_spread_widening() else 0.0,
            'normalized_spread': self.spread_tracker.spread_normalized_by_price(),
            'volume_trend': 1.0 if self.volume_analyzer.get_volume_trend() == "increasing" else 0.0,
        }
    
    def add_market_data(self, bid_price: float, ask_price: float, bid_qty: float, ask_qty: float, 
                       timestamp: float = None):
        """Add market data to all analyzers."""
        if timestamp is None:
            timestamp = time.time()
        
        mid_price = (bid_price + ask_price) / 2
        spread = ask_price - bid_price
        
        # Create order book snapshot
        snapshot = OrderBookSnapshot(
            timestamp=timestamp,
            bids=[(bid_price, bid_qty)],
            asks=[(ask_price, ask_qty)],
            mid_price=mid_price,
            spread=spread,
            bid_volume=bid_qty,
            ask_volume=ask_qty
        )
        
        self.order_book_analyzer.add_snapshot(snapshot)
        self.spread_tracker.add_data_point(spread, mid_price)
        self.volume_analyzer.add_volume_data(mid_price, bid_qty + ask_qty, timestamp)