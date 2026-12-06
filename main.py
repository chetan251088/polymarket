"""
Polymarket BTC Scalping Bot - Entry Point.

Usage:
    python main.py              # Start with default settings (DRY RUN)
    python main.py --live       # Start in LIVE mode (requires .env with PRIVATE_KEY)

Dashboard available at http://localhost:8080
"""

import asyncio
import signal
import sys
import os

# Add project root to path
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from config.settings import get_settings
from core.bot import TradingBot
from utils.logger import setup_logging, get_logger


def main():
    settings = get_settings()

    # Override dry_run if --live flag passed
    if "--live" in sys.argv:
        settings.dry_run = False

    setup_logging(settings.log_level)
    log = get_logger("main")

    log.info(
        "polymarket_btc_scalper",
        version="1.0.0",
        mode="LIVE" if not settings.dry_run else "DRY_RUN",
        dashboard_port=settings.dashboard.port,
    )

    if not settings.dry_run and not settings.polymarket.private_key:
        log.error("PRIVATE_KEY required for live trading. Set in .env file.")
        sys.exit(1)

    bot = TradingBot(settings)

    # Handle graceful shutdown
    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    shutdown_task = None
    shutdown_requested = False

    def shutdown_handler(sig, frame):
        nonlocal shutdown_task, shutdown_requested
        if shutdown_requested:
            return
        shutdown_requested = True
        log.info("shutdown_signal_received", signal=sig)
        try:
            shutdown_task = loop.create_task(bot.stop())
        except RuntimeError:
            # Loop may already be closing
            pass

    signal.signal(signal.SIGINT, shutdown_handler)
    signal.signal(signal.SIGTERM, shutdown_handler)

    try:
        loop.run_until_complete(bot.start())
    except KeyboardInterrupt:
        log.info("keyboard_interrupt")
        if not shutdown_requested:
            shutdown_handler("keyboard_interrupt", None)
    finally:
        # Ensure shutdown task has completed before closing the loop.
        if shutdown_task is not None and not shutdown_task.done():
            try:
                loop.run_until_complete(asyncio.wait_for(shutdown_task, timeout=12))
            except Exception as e:
                log.warning("shutdown_task_incomplete", error=str(e))

        # Drain/cancel any remaining tasks to avoid "Task was destroyed but pending".
        pending = [t for t in asyncio.all_tasks(loop) if not t.done()]
        if pending:
            for task in pending:
                task.cancel()
            try:
                loop.run_until_complete(asyncio.gather(*pending, return_exceptions=True))
            except Exception:
                pass

        loop.close()
        log.info("bot_exited")


if __name__ == "__main__":
    main()
