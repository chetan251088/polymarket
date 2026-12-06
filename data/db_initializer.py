"""
Database initialization and management for the AI trading optimizer.
"""

import sqlite3
import os
from typing import Optional


class DatabaseInitializer:
    """Initialize and manage the database for AI trading optimizer."""
    
    def __init__(self, db_path: str = "data/bot.db"):
        self.db_path = db_path
        # Ensure the data directory exists
        os.makedirs(os.path.dirname(os.path.abspath(db_path)), exist_ok=True)
    
    def initialize_database(self):
        """Initialize the database with required tables."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        # Create trade_events table
        cursor.execute('''
            CREATE TABLE IF NOT EXISTS trade_events (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                timestamp REAL,
                market_id TEXT,
                entry_time_remaining REAL,
                entry_odds REAL,
                exit_odds REAL,
                entry_price REAL,
                exit_price REAL,
                position_size REAL,
                pnl REAL,
                pnl_percentage REAL,
                win_probability REAL,
                market_probability REAL,
                edge REAL,
                btc_price REAL,
                btc_momentum REAL,
                volatility REAL,
                volume REAL,
                sentiment_score REAL,
                news_impact REAL,
                is_profitable INTEGER,
                entry_reason TEXT,
                exit_reason TEXT,
                time_to_resolution REAL,
                created_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
            )
        ''')
        
        # Create indexes for better query performance
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_timestamp ON trade_events(timestamp)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_market_id ON trade_events(market_id)')
        cursor.execute('CREATE INDEX IF NOT EXISTS idx_created_at ON trade_events(created_at)')
        
        conn.commit()
        conn.close()
        print(f"Database initialized successfully at {self.db_path}")
    
    def insert_trade_event(self, 
                          timestamp: float,
                          market_id: str,
                          entry_time_remaining: float,
                          entry_odds: float,
                          exit_odds: float,
                          entry_price: float,
                          exit_price: float,
                          position_size: float,
                          pnl: float,
                          pnl_percentage: float,
                          win_probability: float,
                          market_probability: float,
                          edge: float,
                          btc_price: float,
                          btc_momentum: float,
                          volatility: float,
                          volume: float,
                          sentiment_score: float,
                          news_impact: float,
                          is_profitable: bool,
                          entry_reason: str,
                          exit_reason: str,
                          time_to_resolution: float) -> int:
        """Insert a trade event into the database."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            INSERT INTO trade_events (
                timestamp, market_id, entry_time_remaining, entry_odds, exit_odds,
                entry_price, exit_price, position_size, pnl, pnl_percentage,
                win_probability, market_probability, edge, btc_price, btc_momentum,
                volatility, volume, sentiment_score, news_impact, is_profitable,
                entry_reason, exit_reason, time_to_resolution
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ''', (
            timestamp, market_id, entry_time_remaining, entry_odds, exit_odds,
            entry_price, exit_price, position_size, pnl, pnl_percentage,
            win_probability, market_probability, edge, btc_price, btc_momentum,
            volatility, volume, sentiment_score, news_impact, int(is_profitable),
            entry_reason, exit_reason, time_to_resolution
        ))
        
        trade_id = cursor.lastrowid
        conn.commit()
        conn.close()
        
        return trade_id
    
    def get_trade_events(self, limit: int = 100) -> list:
        """Retrieve trade events from the database."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('''
            SELECT * FROM trade_events 
            ORDER BY timestamp DESC 
            LIMIT ?
        ''', (limit,))
        
        rows = cursor.fetchall()
        column_names = [description[0] for description in cursor.description]
        
        # Convert to list of dictionaries
        results = []
        for row in rows:
            results.append(dict(zip(column_names, row)))
        
        conn.close()
        return results
    
    def get_trade_count(self) -> int:
        """Get the total count of trade events."""
        conn = sqlite3.connect(self.db_path)
        cursor = conn.cursor()
        
        cursor.execute('SELECT COUNT(*) FROM trade_events')
        count = cursor.fetchone()[0]
        
        conn.close()
        return count


def main():
    """Initialize the database when this script is run directly."""
    initializer = DatabaseInitializer()
    initializer.initialize_database()
    
    print("Database initialized successfully!")
    print(f"Table 'trade_events' created in {initializer.db_path}")
    print(f"Current trade count: {initializer.get_trade_count()}")


if __name__ == "__main__":
    main()