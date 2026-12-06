"""
Integration layer between AI optimizer and main trading strategy.
"""

import asyncio
import time
from typing import Dict, Tuple, Optional
from dataclasses import dataclass
from strategy.strategies.btc_scalp import BtcScalpStrategy, ScalpSignal, SignalType
from strategy.market_scanner import TrackedMarket
from feeds.price_aggregator import AggregatedState
from ai.trading_optimizer import AITradingOptimizer, TradeEvent
from config.settings import ScalpConfig, RiskConfig, NewsConfig
from utils.logger import get_logger


@dataclass
class AIOptimizedSignal:
    """Enhanced signal with AI recommendations."""
    original_signal: ScalpSignal
    ai_should_enter: bool
    ai_position_size: float
    ai_confidence: float
    ai_reasoning: str
    timing_recommendation: str
    fallback_to_base_signal: bool = False


class AIOptimizedBtcScalpStrategy:
    """
    AI-enhanced version of the BTC scalping strategy that incorporates
    machine learning recommendations for timing and position sizing.
    """
    
    def __init__(self, scalp_config: ScalpConfig, risk_config: RiskConfig, news_config: NewsConfig = None):
        # Check if AI optimization is enabled
        self.ai_enabled = scalp_config.ai_optimized_trading
        
        # Initialize the base strategy
        self.base_strategy = BtcScalpStrategy(scalp_config, risk_config, news_config)
        
        if self.ai_enabled:
            # Initialize the AI optimizer
            self.ai_optimizer = AITradingOptimizer(db_path="data/bot.db")
            
            # Try to load existing model, otherwise train a new one
            if not self.ai_optimizer.load_model("models/trading_optimizer.pkl"):
                # If no saved model, try to train from existing data
                self.ai_optimizer.train_model()
            
            self.logger = get_logger("ai_btc_scalp")
            self.last_training_time = time.time()
            self.training_interval = 3600  # Train every hour
        else:
            self.logger = get_logger("btc_scalp")
            self.logger.info("AI optimization disabled, using base strategy only")
        
    def evaluate(
        self,
        state: AggregatedState,
        market: Optional[TrackedMarket],
        has_position: bool = False,
        position_pnl_pct: float = 0.0,
        position_age_seconds: float = 0.0,
        position_side: str = "",
    ) -> ScalpSignal:
        """
        Enhanced evaluation that incorporates AI recommendations when enabled.
        """
        # Get the base strategy signal
        base_signal = self.base_strategy.evaluate(
            state, market, has_position, position_pnl_pct, position_age_seconds, position_side
        )
        
        # If AI is disabled, return base signal
        if not self.ai_enabled:
            return base_signal
        
        # If in position, defer to base strategy for exit decisions
        if has_position:
            return base_signal
        
        # If base strategy doesn't recommend entry, don't override
        if base_signal.signal_type == SignalType.NONE:
            return base_signal
        
        # If base strategy recommends entry, enhance with AI recommendations
        if base_signal.signal_type in [SignalType.BUY_UP, SignalType.BUY_DOWN]:
            ai_enhanced_signal = self._enhance_with_ai_recommendations(
                base_signal, state, market
            )

            # If AI model is not ready (scaler/model missing), fail open to base signal.
            if ai_enhanced_signal.fallback_to_base_signal:
                self.logger.warning(
                    "ai_signal_bypassed",
                    market_id=market.market_id if market else "N/A",
                    base_reason=base_signal.reason,
                    ai_reasoning=ai_enhanced_signal.ai_reasoning,
                )
                return base_signal
            
            # Apply AI recommendations
            if ai_enhanced_signal.ai_should_enter:
                # Update position size based on AI recommendation
                ai_enhanced_signal.original_signal.size = ai_enhanced_signal.ai_position_size
                # Update reason to include AI reasoning
                ai_enhanced_signal.original_signal.reason = f"{base_signal.reason}_ai_optimized_{ai_enhanced_signal.timing_recommendation}"
                
                self.logger.info(
                    "ai_signal_applied",
                    market_id=market.market_id if market else "N/A",
                    original_size=base_signal.size,
                    ai_recommended_size=ai_enhanced_signal.ai_position_size,
                    ai_confidence=f"{ai_enhanced_signal.ai_confidence:.2f}",
                    reasoning=ai_enhanced_signal.ai_reasoning
                )
                
                return ai_enhanced_signal.original_signal
            else:
                # AI recommends not to enter despite base signal
                self.logger.info(
                    "ai_signal_rejected",
                    market_id=market.market_id if market else "N/A",
                    base_reason=base_signal.reason,
                    ai_reasoning=ai_enhanced_signal.ai_reasoning
                )
                return ScalpSignal(signal_type=SignalType.NONE, timestamp=time.time())
        
        return base_signal
    
    def _enhance_with_ai_recommendations(
        self, 
        base_signal: ScalpSignal, 
        state: AggregatedState, 
        market: Optional[TrackedMarket]
    ) -> AIOptimizedSignal:
        """Enhance base signal with AI recommendations."""
        if not market:
            return AIOptimizedSignal(
                original_signal=base_signal,
                ai_should_enter=True,
                ai_position_size=base_signal.size,
                ai_confidence=0.5,
                ai_reasoning="No market data available",
                timing_recommendation="standard"
            )
        
        # Prepare features for AI model
        current_features = {
            'entry_time_remaining': market.seconds_remaining,
            'entry_odds': base_signal.price,  # Current market price as odds proxy
            'win_probability': base_signal.win_probability if hasattr(base_signal, 'win_probability') else 0.5,
            'market_probability': base_signal.market_probability if hasattr(base_signal, 'market_probability') else base_signal.price,
            'edge': base_signal.edge_pct if hasattr(base_signal, 'edge_pct') else 0.0,
            'btc_price': state.median_price,
            'btc_momentum': state.momentum,
            'volatility': getattr(state, 'volatility', 0.01),  # Assuming volatility attribute exists
            'volume': getattr(state, 'volume', 1000),  # Assuming volume attribute exists
            'sentiment_score': 0.0,  # Would come from news integration
            'news_impact': 0.0,  # Would come from news integration
            'time_to_resolution': market.seconds_remaining,
            'base_position_size': base_signal.size,
            'max_position_size': self.base_strategy._risk.max_position_size_usd
        }
        
        # Get AI recommendation
        recommendation = self.ai_optimizer.predict_optimal_timing_and_size(current_features)
        fallback_to_base = bool(recommendation.get("fallback_to_base_signal", False))
        fallback_reason = str(recommendation.get("fallback_reason", "") or "")
        ai_reasoning = recommendation.get('reasoning', 'Unknown')
        if fallback_reason:
            ai_reasoning = f"{ai_reasoning}; fallback_reason={fallback_reason}"
        
        return AIOptimizedSignal(
            original_signal=base_signal,
            ai_should_enter=recommendation['should_enter'],
            ai_position_size=recommendation['recommended_position_size'],
            ai_confidence=recommendation['confidence_score'],
            ai_reasoning=ai_reasoning,
            timing_recommendation=recommendation['timing_recommendation'],
            fallback_to_base_signal=fallback_to_base,
        )
    
    def on_position_closed(self, market_id: str, reason: str, pnl: float = 0.0, 
                          entry_price: float = 0.0, exit_price: float = 0.0):
        """Record trade outcome for AI learning."""
        # Call base strategy method
        self.base_strategy.on_position_closed(market_id, reason, pnl, entry_price, exit_price)
        
        # Store trade event for AI learning
        if hasattr(self, '_last_evaluated_market') and self._last_evaluated_market:
            trade_event = TradeEvent(
                timestamp=time.time(),
                market_id=market_id,
                entry_time_remaining=self._last_evaluated_market.seconds_remaining,
                entry_odds=entry_price,
                exit_odds=exit_price,
                entry_price=entry_price,
                exit_price=exit_price,
                position_size=0.0,  # Would need to track this from opening
                pnl=pnl,
                pnl_percentage=pnl,  # Simplified
                win_probability=0.0,  # Would come from signal
                market_probability=0.0,  # Would come from signal
                edge=0.0,  # Would come from signal
                btc_price=0.0,  # Would come from state
                btc_momentum=0.0,  # Would come from state
                volatility=0.01,  # Would come from state
                volume=1000,  # Would come from state
                sentiment_score=0.0,  # Would come from news
                news_impact=0.0,  # Would come from news
                is_profitable=pnl > 0,
                entry_reason=reason,
                exit_reason=reason,
                time_to_resolution=0.0  # Would need to calculate
            )
            
            self.ai_optimizer.store_trade_event(trade_event)
        
        # Periodically retrain the model
        if time.time() - self.last_training_time > self.training_interval:
            self.logger.info("Retraining AI model with new data...")
            self.ai_optimizer.train_model()
            self.ai_optimizer.save_model("models/trading_optimizer.pkl")
            self.last_training_time = time.time()
    
    def on_position_opened(self, market_id: str, position_size: float = 0.0):
        """Track position opening for AI learning."""
        self.base_strategy.on_position_opened(market_id)
    
    def get_model_status(self) -> dict:
        """Get status of both base strategy and AI optimizer."""
        base_status = self.base_strategy.get_model_status()
        ai_status = {
            'ai_model_trained': self.ai_optimizer.is_trained,
            'trade_history_size': len(self.ai_optimizer.trade_history),
            'last_training_time': self.last_training_time
        }
        
        return {**base_status, **ai_status}
    
    def reset_position(self):
        """Reset position state."""
        self.base_strategy.reset_position()
    
    def on_market_resolved(
        self,
        market_id: str,
        reference_price: float,
        final_price: float,
        resolved_ts: float = 0.0,
    ):
        """Handle market resolution."""
        self.base_strategy.on_market_resolved(market_id, reference_price, final_price, resolved_ts)
    
    def export_model_state(self) -> dict:
        """Export model state."""
        return self.base_strategy.export_model_state()
    
    def load_model_state(self, payload: dict):
        """Load model state."""
        self.base_strategy.load_model_state(payload)
    
    def on_window_transition(self, new_market_id: str):
        """Handle window transition."""
        self.base_strategy.on_window_transition(new_market_id)
