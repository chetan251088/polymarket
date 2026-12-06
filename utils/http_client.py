"""
Shared aiohttp HTTP client helpers.
"""

import ssl
import sys
import aiohttp


def create_tcp_connector() -> aiohttp.TCPConnector:
    """Create a connector with Windows-safe DNS behavior."""
    kwargs = {
        "limit": 100,
        "ttl_dns_cache": 300,
        "use_dns_cache": True,
        "ssl": ssl.create_default_context(),
        "force_close": False,
        "enable_cleanup_closed": True,
    }

    # On Windows, avoid aiodns resolver instability by using threads.
    if sys.platform == "win32":
        kwargs["resolver"] = aiohttp.ThreadedResolver()

    return aiohttp.TCPConnector(**kwargs)
