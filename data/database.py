"""
SQLite persistence layer for trade history, P&L tracking, and bot state.
Uses aiosqlite for async operations.
"""

import aiosqlite
import time
import orjson
from pathlib import Path
from typing import List, Dict, Optional
from utils.logger import get_logger

log = get_logger("database")


class Database:
    """Async SQLite database for trade persistence."""

    def __init__(self, db_path: str = "data/bot.db"):
        self._db_path = db_path
        self._db: Optional[aiosqlite.Connection] = None

    async def initialize(self):
        """Create database and tables."""
        Path(self._db_path).parent.mkdir(parents=True, exist_ok=True)
        self._db = await aiosqlite.connect(self._db_path)
        await self._db.execute("PRAGMA journal_mode=WAL")
        await self._db.execute("PRAGMA synchronous=NORMAL")

        await self._db.executescript("""
            CREATE TABLE IF NOT EXISTS trades (
                id TEXT PRIMARY KEY,
                market_id TEXT,
                token_id TEXT,
                side TEXT,
                entry_price REAL,
                exit_price REAL,
                size_usd REAL,
                size_shares REAL,
                pnl REAL,
                entry_time REAL,
                exit_time REAL,
                hold_seconds REAL,
                exit_reason TEXT,
                btc_entry_price REAL,
                btc_exit_price REAL,
                strategy TEXT DEFAULT 'btc_scalp',
                created_at REAL
            );

            CREATE TABLE IF NOT EXISTS daily_stats (
                date TEXT PRIMARY KEY,
                total_pnl REAL,
                trades_count INTEGER,
                wins INTEGER,
                losses INTEGER,
                win_rate REAL,
                max_drawdown REAL,
                best_trade REAL,
                worst_trade REAL
            );

            CREATE TABLE IF NOT EXISTS bot_state (
                key TEXT PRIMARY KEY,
                value TEXT,
                updated_at REAL
            );

            CREATE INDEX IF NOT EXISTS idx_trades_time ON trades(entry_time);
            CREATE INDEX IF NOT EXISTS idx_trades_market ON trades(market_id);
        """)
        await self._db.commit()
        log.info("database_initialized", path=self._db_path)

    async def record_trade(
        self,
        trade_id: str,
        market_id: str,
        token_id: str,
        side: str,
        entry_price: float,
        exit_price: float,
        size_usd: float,
        size_shares: float,
        pnl: float,
        entry_time: float,
        exit_time: float,
        exit_reason: str,
        btc_entry_price: float = 0.0,
        btc_exit_price: float = 0.0,
    ):
        """Record a completed trade."""
        await self._db.execute(
            """INSERT OR REPLACE INTO trades
            (id, market_id, token_id, side, entry_price, exit_price,
             size_usd, size_shares, pnl, entry_time, exit_time,
             hold_seconds, exit_reason, btc_entry_price, btc_exit_price, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
            (
                trade_id, market_id, token_id, side,
                entry_price, exit_price, size_usd, size_shares,
                pnl, entry_time, exit_time,
                exit_time - entry_time, exit_reason,
                btc_entry_price, btc_exit_price, time.time(),
            ),
        )
        await self._db.commit()

    async def get_recent_trades(self, limit: int = 50) -> List[Dict]:
        """Get recent trades."""
        cursor = await self._db.execute(
            "SELECT * FROM trades ORDER BY exit_time DESC LIMIT ?", (limit,)
        )
        rows = await cursor.fetchall()
        columns = [d[0] for d in cursor.description]
        return [dict(zip(columns, row)) for row in rows]

    async def get_daily_pnl(self, days: int = 30) -> List[Dict]:
        """Get daily P&L for the last N days."""
        cursor = await self._db.execute(
            "SELECT * FROM daily_stats ORDER BY date DESC LIMIT ?", (days,)
        )
        rows = await cursor.fetchall()
        columns = [d[0] for d in cursor.description]
        return [dict(zip(columns, row)) for row in rows]

    async def get_total_stats(self) -> Dict:
        """Get overall trading statistics."""
        cursor = await self._db.execute("""
            SELECT
                COUNT(*) as total_trades,
                SUM(pnl) as total_pnl,
                SUM(CASE WHEN pnl > 0 THEN 1 ELSE 0 END) as wins,
                SUM(CASE WHEN pnl <= 0 THEN 1 ELSE 0 END) as losses,
                AVG(pnl) as avg_pnl,
                MAX(pnl) as best_trade,
                MIN(pnl) as worst_trade,
                AVG(hold_seconds) as avg_hold_time
            FROM trades
        """)
        row = await cursor.fetchone()
        columns = [d[0] for d in cursor.description]
        return dict(zip(columns, row)) if row else {}

    async def save_state(self, key: str, value: any):
        """Save bot state."""
        await self._db.execute(
            "INSERT OR REPLACE INTO bot_state (key, value, updated_at) VALUES (?, ?, ?)",
            (key, orjson.dumps(value).decode(), time.time()),
        )
        await self._db.commit()

    async def load_state(self, key: str, default=None):
        """Load bot state."""
        cursor = await self._db.execute(
            "SELECT value FROM bot_state WHERE key = ?", (key,)
        )
        row = await cursor.fetchone()
        if row:
            return orjson.loads(row[0])
        return default

    async def close(self):
        if self._db:
            await self._db.close()
