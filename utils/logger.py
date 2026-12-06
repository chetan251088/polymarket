"""
Structured logging for the trading bot.
Uses structlog for fast, structured, async-friendly logging.
"""

import sys
import asyncio
import structlog
from collections import deque
from datetime import datetime, timezone


# Global event bus for dashboard
_event_queue: asyncio.Queue | None = None
_log_buffer: deque = deque(maxlen=1000)


def get_event_queue() -> asyncio.Queue:
    """Get or create the global event queue for dashboard updates."""
    global _event_queue
    if _event_queue is None:
        _event_queue = asyncio.Queue(maxsize=10000)
    return _event_queue


def get_log_buffer() -> deque:
    """Get the log buffer for dashboard history."""
    return _log_buffer


def _add_timestamp(logger, method_name, event_dict):
    event_dict["timestamp"] = datetime.now(timezone.utc).isoformat()
    return event_dict


def _push_to_queue(logger, method_name, event_dict):
    """Non-blocking push to event queue for dashboard."""
    global _event_queue
    if _event_queue is not None:
        try:
            _event_queue.put_nowait({
                "type": "log",
                "level": method_name,
                **event_dict,
            })
        except asyncio.QueueFull:
            pass  # Never block the hot path
    _log_buffer.append(event_dict)
    return event_dict


def setup_logging(level: str = "INFO"):
    """Configure structlog for the bot."""
    structlog.configure(
        processors=[
            structlog.contextvars.merge_contextvars,
            _add_timestamp,
            structlog.stdlib.add_log_level,
            structlog.dev.set_exc_info,
            _push_to_queue,
            structlog.dev.ConsoleRenderer(colors=True),
        ],
        wrapper_class=structlog.make_filtering_bound_logger(
            getattr(structlog, level.upper(), structlog.INFO) if hasattr(structlog, level.upper()) else 20
        ),
        context_class=dict,
        logger_factory=structlog.PrintLoggerFactory(file=sys.stderr),
        cache_logger_on_first_use=True,
    )


def get_logger(name: str = "bot"):
    """Get a named logger instance."""
    return structlog.get_logger(name)
