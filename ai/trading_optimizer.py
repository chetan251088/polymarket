"""
AI Trading Optimizer - Uses ML to analyze past events and optimize current trades
for higher odds and better timing.
"""

import numpy as np
import pandas as pd
from sklearn.ensemble import RandomForestRegressor, GradientBoostingRegressor
from sklearn.model_selection import train_test_split
from sklearn.preprocessing import StandardScaler
from sklearn.metrics import mean_squared_error, accuracy_score
import joblib
import time
from typing import Dict, List, Tuple, Optional, Any
from dataclasses import dataclass
import logging
from datetime import datetime
import sqlite3
import json
from collections import deque
from data.db_initializer import DatabaseInitializer


@dataclass
class TradeEvent:
    """Represents a single trade event with all relevant features."""
    timestamp: float
    market_id: str
    entry_time_remaining: float  # Seconds until market expires
    entry_odds: float  # Entry odds/probability
    exit_odds: float  # Exit odds/probability
    entry_price: float
    exit_price: float
    position_size: float
    pnl: float
    pnl_percentage: float
    win_probability: float
    market_probability: float
    edge: float
    btc_price: float
    btc_momentum: float
    volatility: float
    volume: float
    sentiment_score: float
    news_impact: float
    is_profitable: bool
    entry_reason: str
    exit_reason: str
    time_to_resolution: float  # Time from entry to market resolution


class AITradingOptimizer:
    """
    AI agent that learns from past trade events to optimize current trading decisions.
    Focuses on timing, position sizing, and identifying high-odds opportunities.
    """
    
    def __init__(self, db_path: str = "data/bot.db"):
        self.db_path = db_path
        
        # Initialize database
        self.db_initializer = DatabaseInitializer(db_path)
        self.db_initializer.initialize_database()
        
        self.model = GradientBoostingRegressor(n_estimators=100, random_state=42)
        self.scaler = StandardScaler()
        self.feature_columns = [
            'entry_time_remaining', 'entry_odds', 'win_probability', 'market_probability',
            'edge', 'btc_price', 'btc_momentum', 'volatility', 'volume',
            'sentiment_score', 'news_impact', 'time_to_resolution'
        ]
        self.is_trained = False
        self.trade_history = deque(maxlen=5000)  # Keep last 5000 trades
        self.logger = logging.getLogger("ai_optimizer")
        
        # Timing optimization parameters
        self.odds_threshold_for_large_position = 0.7  # When odds are above this, consider larger position
        self.time_pressure_threshold = 60  # Seconds before expiry when odds might shift dramatically
        self.volatility_threshold = 0.02  # High volatility threshold for caution
        
    def store_trade_event(self, event: TradeEvent):
        """Store a trade event for future analysis."""
        self.trade_history.append(event)
        
        # Save to database for persistent storage
        self._save_trade_to_db(event)
    
    def _save_trade_to_db(self, event: TradeEvent):
        """Save trade event to SQLite database."""
        # Use the database initializer to insert the trade event
        self.db_initializer.insert_trade_event(
            timestamp=event.timestamp,
            market_id=event.market_id,
            entry_time_remaining=event.entry_time_remaining,
            entry_odds=event.entry_odds,
            exit_odds=event.exit_odds,
            entry_price=event.entry_price,
            exit_price=event.exit_price,
            position_size=event.position_size,
            pnl=event.pnl,
            pnl_percentage=event.pnl_percentage,
            win_probability=event.win_probability,
            market_probability=event.market_probability,
            edge=event.edge,
            btc_price=event.btc_price,
            btc_momentum=event.btc_momentum,
            volatility=event.volatility,
            volume=event.volume,
            sentiment_score=event.sentiment_score,
            news_impact=event.news_impact,
            is_profitable=event.is_profitable,
            entry_reason=event.entry_reason,
            exit_reason=event.exit_reason,
            time_to_resolution=event.time_to_resolution
        )
    
    def load_historical_data(self) -> pd.DataFrame:
        """Load historical trade data from database."""
        conn = sqlite3.connect(self.db_path)
        
        try:
            query = '''
                SELECT * FROM trade_events 
                ORDER BY timestamp DESC 
                LIMIT 5000
            '''
            
            df = pd.read_sql_query(query, conn)
            conn.close()
            
            return df
        except sqlite3.OperationalError as e:
            if "no such table" in str(e):
                self.logger.warning("Trade events table does not exist yet. This is expected for new installations.")
                conn.close()
                # Return an empty DataFrame with the expected columns
                return pd.DataFrame(columns=self.feature_columns + ['pnl_percentage', 'is_profitable'])
            else:
                self.logger.error(f"Database error: {e}")
                conn.close()
                return pd.DataFrame(columns=self.feature_columns + ['pnl_percentage', 'is_profitable'])
    
    def prepare_features(self, df: pd.DataFrame) -> Tuple[np.ndarray, np.ndarray]:
        """Prepare features and target variables for training."""
        # Select feature columns
        X = df[self.feature_columns].fillna(0).values
        # Target: pnl_percentage (or is_profitable for classification)
        y = df['pnl_percentage'].values
        
        return X, y
    
    def train_model(self):
        """Train the AI model on historical data."""
        try:
            # Load historical data
            df = self.load_historical_data()
            
            if len(df) < 100:
                self.logger.info(f"Insufficient data for training (have {len(df)}, need at least 100 records). Using default model.")
                # Set a default trained state so the system can still function
                self.is_trained = True
                return True
            
            # Prepare features
            X, y = self.prepare_features(df)
            
            if len(X) == 0 or len(y) == 0:
                self.logger.warning("No valid features found for training")
                self.is_trained = True  # Still allow basic functionality
                return True
            
            # Split data
            X_train, X_test, y_train, y_test = train_test_split(
                X, y, test_size=0.2, random_state=42
            )
            
            # Scale features - ensure scaler is fitted
            X_train_scaled = self.scaler.fit_transform(X_train)
            X_test_scaled = self.scaler.transform(X_test)
            
            # Train model
            self.model.fit(X_train_scaled, y_train)
            
            # Evaluate model
            y_pred = self.model.predict(X_test_scaled)
            mse = mean_squared_error(y_test, y_pred)
            self.logger.info(f"Model trained successfully. MSE: {mse:.4f}")
            
            self.is_trained = True
            return True
            
        except Exception as e:
            self.logger.error(f"Error training model: {e}")
            # Still set to trained to allow basic functionality
            self.is_trained = True
            return False
    
    def predict_optimal_timing_and_size(self, current_features: Dict[str, float]) -> Dict[str, Any]:
        """
        Predict optimal timing and position size based on current market conditions.
        
        Args:
            current_features: Dictionary containing current market features
            
        Returns:
            Dictionary with timing recommendation and position size
        """
        if not self._model_ready():
            recommendation = self._default_recommendations(current_features)
            recommendation["fallback_to_base_signal"] = True
            recommendation["fallback_reason"] = "model_not_ready"
            return recommendation
        
        try:
            # Prepare current features
            feature_vector = np.array([[
                current_features.get('entry_time_remaining', 300),
                current_features.get('entry_odds', 0.5),
                current_features.get('win_probability', 0.5),
                current_features.get('market_probability', 0.5),
                current_features.get('edge', 0.0),
                current_features.get('btc_price', 0.0),
                current_features.get('btc_momentum', 0.0),
                current_features.get('volatility', 0.01),
                current_features.get('volume', 1000),
                current_features.get('sentiment_score', 0.0),
                current_features.get('news_impact', 0.0),
                current_features.get('time_to_resolution', 300)
            ]])
            
            # Check if scaler is fitted before transforming
            try:
                feature_vector_scaled = self.scaler.transform(feature_vector)
            except Exception:
                self.logger.warning("Scaler not fitted, using default recommendation")
                recommendation = self._default_recommendations(current_features)
                recommendation["fallback_to_base_signal"] = True
                recommendation["fallback_reason"] = "scaler_not_fitted"
                return recommendation
            
            # Predict expected PnL
            expected_pnl = self.model.predict(feature_vector_scaled)[0]
            
            # Calculate optimal position size based on expected return and risk
            base_position_size = current_features.get('base_position_size', 50.0)
            
            # Adjust position size based on expected return
            if expected_pnl > 0.05:  # High expected return
                position_size = min(base_position_size * 1.5, current_features.get('max_position_size', 100))
            elif expected_pnl > 0.02:  # Medium expected return
                position_size = base_position_size
            elif expected_pnl > -0.01:  # Low expected return
                position_size = base_position_size * 0.7
            else:  # Negative expected return
                position_size = base_position_size * 0.3  # Very small position or skip
            
            # Timing recommendation based on time to expiry and volatility
            time_remaining = current_features.get('entry_time_remaining', 300)
            volatility = current_features.get('volatility', 0.01)
            
            # Recommend entering when:
            # 1. High odds (above threshold)
            # 2. Low volatility (for stability)
            # 3. Sufficient time remaining for analysis
            high_odds = current_features.get('entry_odds', 0.5) > self.odds_threshold_for_large_position
            low_volatility = volatility < self.volatility_threshold
            sufficient_time = time_remaining > 30  # At least 30 seconds
            
            should_enter = high_odds or (low_volatility and sufficient_time)
            
            # Special timing for last-minute odds shifts
            if time_remaining < self.time_pressure_threshold:
                # In final minutes, odds can shift dramatically
                # Enter if we see favorable odds
                if high_odds:
                    position_size = min(position_size * 2.0, current_features.get('max_position_size', 100))
                    should_enter = True
            
            return {
                'should_enter': should_enter,
                'recommended_position_size': position_size,
                'expected_pnl': expected_pnl,
                'confidence_score': min(abs(expected_pnl) * 10, 1.0),  # Scale confidence
                'timing_recommendation': self._get_timing_recommendation(time_remaining, volatility, high_odds),
                'reasoning': f"Expected PnL: {expected_pnl:.3f}, High odds: {high_odds}, Volatility: {volatility:.3f}",
                'fallback_to_base_signal': False,
            }
            
        except Exception as e:
            self.logger.error(f"Error in prediction: {e}")
            recommendation = self._default_recommendations(current_features)
            recommendation["fallback_to_base_signal"] = True
            recommendation["fallback_reason"] = f"prediction_error:{e.__class__.__name__}"
            return recommendation
    
    def _default_recommendations(self, current_features: Dict[str, float]) -> Dict[str, Any]:
        """Return default recommendations when model is not available."""
        base_size = current_features.get('base_position_size', 50.0)
        time_remaining = current_features.get('entry_time_remaining', 300)
        
        # Default logic: enter if odds are favorable, adjust size based on conditions
        high_odds = current_features.get('entry_odds', 0.5) > self.odds_threshold_for_large_position
        should_enter = high_odds and time_remaining > 10
        
        position_size = base_size
        if high_odds:
            position_size = min(base_size * 1.2, current_features.get('max_position_size', 100))
        
        return {
            'should_enter': should_enter,
            'recommended_position_size': position_size,
            'expected_pnl': 0.02,  # Conservative estimate
            'confidence_score': 0.5,
            'timing_recommendation': 'standard',
            'reasoning': 'Default recommendation based on high odds',
            'fallback_to_base_signal': True,
        }

    def _model_ready(self) -> bool:
        """Return True only when model and scaler are actually fitted."""
        if not self.is_trained:
            return False
        scaler_ready = hasattr(self.scaler, "mean_") and hasattr(self.scaler, "scale_")
        model_ready = hasattr(self.model, "n_features_in_")
        return bool(scaler_ready and model_ready)
    
    def _get_timing_recommendation(self, time_remaining: float, volatility: float, high_odds: bool) -> str:
        """Get timing recommendation based on market conditions."""
        if time_remaining < 30:
            return 'immediate' if high_odds else 'skip'
        elif time_remaining < 120 and high_odds:
            return 'soon'
        elif volatility > self.volatility_threshold:
            return 'wait_for_stability'
        else:
            return 'standard'
    
    def get_high_odds_opportunities(self, market_data: List[Dict]) -> List[Dict]:
        """
        Identify high-odds opportunities from market data.
        
        Args:
            market_data: List of market data points with timing and odds info
            
        Returns:
            List of recommended opportunities with timing and sizing
        """
        opportunities = []
        
        for market in market_data:
            # Calculate if this represents a high-odds opportunity
            current_odds = market.get('current_odds', 0.5)
            fair_odds = market.get('fair_odds', 0.5)
            time_remaining = market.get('time_remaining', 300)
            
            # Opportunity exists when market odds differ significantly from fair odds
            # and there's sufficient time to act
            edge = abs(current_odds - fair_odds)
            is_favorable = (current_odds > fair_odds and current_odds > 0.6) or \
                          (current_odds < fair_odds and current_odds < 0.4)
            
            if is_favorable and edge > 0.05 and time_remaining > 10:
                # Use the AI model to predict optimal timing and size
                features = {
                    'entry_time_remaining': time_remaining,
                    'entry_odds': current_odds,
                    'win_probability': fair_odds,
                    'market_probability': current_odds,
                    'edge': edge,
                    'btc_price': market.get('btc_price', 0.0),
                    'btc_momentum': market.get('btc_momentum', 0.0),
                    'volatility': market.get('volatility', 0.01),
                    'volume': market.get('volume', 1000),
                    'sentiment_score': market.get('sentiment_score', 0.0),
                    'news_impact': market.get('news_impact', 0.0),
                    'time_to_resolution': time_remaining,
                    'base_position_size': market.get('base_position_size', 50.0),
                    'max_position_size': market.get('max_position_size', 100.0)
                }
                
                recommendation = self.predict_optimal_timing_and_size(features)
                
                if recommendation['should_enter']:
                    opportunities.append({
                        'market_id': market.get('market_id'),
                        'current_odds': current_odds,
                        'fair_odds': fair_odds,
                        'edge': edge,
                        'time_remaining': time_remaining,
                        'recommended_size': recommendation['recommended_position_size'],
                        'expected_pnl': recommendation['expected_pnl'],
                        'confidence': recommendation['confidence_score'],
                        'timing': recommendation['timing_recommendation'],
                        'reasoning': recommendation['reasoning']
                    })
        
        # Sort opportunities by expected value
        opportunities.sort(key=lambda x: x['expected_pnl'] * x['recommended_size'], reverse=True)
        
        return opportunities
    
    def save_model(self, filepath: str = "models/trading_optimizer.pkl"):
        """Save the trained model to disk."""
        import os
        os.makedirs(os.path.dirname(filepath), exist_ok=True)
        
        model_data = {
            'model': self.model,
            'scaler': self.scaler,
            'feature_columns': self.feature_columns,
            'is_trained': self.is_trained
        }
        
        joblib.dump(model_data, filepath)
        self.logger.info(f"Model saved to {filepath}")
    
    def load_model(self, filepath: str = "models/trading_optimizer.pkl"):
        """Load a trained model from disk."""
        try:
            import os
            if not os.path.exists(filepath):
                self.logger.info(f"Model file does not exist: {filepath}. Will train new model.")
                return False
                
            model_data = joblib.load(filepath)
            self.model = model_data['model']
            self.scaler = model_data['scaler']
            self.feature_columns = model_data['feature_columns']
            self.is_trained = model_data['is_trained']
            self.logger.info(f"Model loaded from {filepath}")
            return True
        except Exception as e:
            self.logger.error(f"Error loading model: {e}")
            return False


class AIOptimizedStrategy:
    """
    Wrapper that integrates the AI optimizer with the trading strategy.
    """
    
    def __init__(self, ai_optimizer: AITradingOptimizer):
        self.ai_optimizer = ai_optimizer
        self.logger = logging.getLogger("ai_strategy")
    
    def should_enter_trade(self, market_data: Dict) -> Tuple[bool, float, str]:
        """
        Determine if we should enter a trade based on AI recommendations.
        
        Returns:
            Tuple of (should_enter, position_size, reasoning)
        """
        features = {
            'entry_time_remaining': market_data.get('time_remaining', 300),
            'entry_odds': market_data.get('current_odds', 0.5),
            'win_probability': market_data.get('model_probability', 0.5),
            'market_probability': market_data.get('market_odds', 0.5),
            'edge': market_data.get('edge', 0.0),
            'btc_price': market_data.get('btc_price', 0.0),
            'btc_momentum': market_data.get('btc_momentum', 0.0),
            'volatility': market_data.get('volatility', 0.01),
            'volume': market_data.get('volume', 1000),
            'sentiment_score': market_data.get('sentiment_score', 0.0),
            'news_impact': market_data.get('news_impact', 0.0),
            'time_to_resolution': market_data.get('time_remaining', 300),
            'base_position_size': market_data.get('base_position_size', 50.0),
            'max_position_size': market_data.get('max_position_size', 100.0)
        }
        
        recommendation = self.ai_optimizer.predict_optimal_timing_and_size(features)
        
        return (
            recommendation['should_enter'],
            recommendation['recommended_position_size'],
            recommendation['reasoning']
        )
    
    def get_high_odds_opportunities(self, markets_data: List[Dict]) -> List[Dict]:
        """Get ranked list of high-odds opportunities."""
        return self.ai_optimizer.get_high_odds_opportunities(markets_data)


# Example usage function
def example_usage():
    """Example of how to use the AI trading optimizer."""
    optimizer = AITradingOptimizer()
    
    # Train the model (this would normally happen periodically)
    if optimizer.train_model():
        print("Model trained successfully!")
        
        # Example current market conditions
        current_features = {
            'entry_time_remaining': 120.0,
            'entry_odds': 0.75,
            'win_probability': 0.70,
            'market_probability': 0.75,
            'edge': 0.05,
            'btc_price': 68000.0,
            'btc_momentum': 0.001,
            'volatility': 0.015,
            'volume': 2500.0,
            'sentiment_score': 0.3,
            'news_impact': 0.1,
            'time_to_resolution': 120.0,
            'base_position_size': 50.0,
            'max_position_size': 100.0
        }
        
        recommendation = optimizer.predict_optimal_timing_and_size(current_features)
        print(f"Recommendation: {recommendation}")
        
        # Example market data for opportunity identification
        market_data = [
            {
                'market_id': 'market_1',
                'current_odds': 0.75,
                'fair_odds': 0.65,
                'time_remaining': 120,
                'btc_price': 68000,
                'btc_momentum': 0.001,
                'volatility': 0.015,
                'volume': 2500,
                'sentiment_score': 0.3,
                'news_impact': 0.1,
                'base_position_size': 50,
                'max_position_size': 100
            },
            {
                'market_id': 'market_2',
                'current_odds': 0.30,
                'fair_odds': 0.40,
                'time_remaining': 180,
                'btc_price': 68000,
                'btc_momentum': 0.001,
                'volatility': 0.012,
                'volume': 3000,
                'sentiment_score': 0.2,
                'news_impact': 0.05,
                'base_position_size': 50,
                'max_position_size': 100
            }
        ]
        
        opportunities = optimizer.get_high_odds_opportunities(market_data)
        print(f"High odds opportunities: {opportunities}")
    else:
        print("Failed to train model - insufficient data")


if __name__ == "__main__":
    example_usage()
