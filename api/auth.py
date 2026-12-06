"""
Polymarket authentication and credential management.
Handles private key → API credentials derivation.
"""

import re
from typing import Any, Optional
from config.settings import PolymarketConfig
from utils.logger import get_logger

log = get_logger("auth")


class PolymarketAuth:
    """Manages Polymarket CLOB authentication."""

    def __init__(self, config: PolymarketConfig):
        self._config = config
        self._api_creds: Optional[Any] = None
        self._client = None

    @property
    def is_authenticated(self) -> bool:
        return self._api_creds is not None

    @staticmethod
    def _is_valid_private_key(private_key: str) -> bool:
        """Return True for 64-hex private keys with optional 0x prefix."""
        key = (private_key or "").strip()
        if key.startswith("0x"):
            key = key[2:]
        return bool(re.fullmatch(r"[0-9a-fA-F]{64}", key))

    @staticmethod
    def _extract_api_key(creds: Any) -> str:
        """Get api key text from dict-style or object-style creds."""
        if creds is None:
            return ""
        if isinstance(creds, dict):
            return str(creds.get("apiKey") or creds.get("api_key") or "")
        return str(getattr(creds, "api_key", "") or getattr(creds, "apiKey", ""))

    async def initialize(self) -> bool:
        """Derive API credentials from private key."""
        if not self._config.private_key:
            log.warning("no_private_key", msg="Running without auth - read-only mode")
            return False

        if not self._is_valid_private_key(self._config.private_key):
            log.warning(
                "invalid_private_key_format",
                msg="Expected 64 hex chars (optionally prefixed with 0x)",
            )
            return False

        try:
            from py_clob_client.client import ClobClient

            # Step 1: Create initial client
            client = ClobClient(
                self._config.clob_url,
                key=self._config.private_key,
                chain_id=self._config.chain_id,
            )

            # Step 2: Derive API credentials
            self._api_creds = client.derive_api_key()
            if not self._api_creds:
                log.error("auth_failed", error="derive_api_key returned no credentials")
                return False

            api_key = self._extract_api_key(self._api_creds)
            log.info(
                "api_creds_derived",
                api_key=(api_key[:8] + "...") if api_key else "unknown",
            )

            # Step 3: Reinitialize with full auth
            self._client = ClobClient(
                self._config.clob_url,
                key=self._config.private_key,
                chain_id=self._config.chain_id,
                creds=self._api_creds,
                signature_type=self._config.signature_type,
                funder=self._config.wallet_address,
            )

            log.info("auth_initialized", signature_type=self._config.signature_type)
            return True

        except Exception as e:
            log.error("auth_failed", error=str(e))
            return False

    def get_client(self):
        """Get the authenticated ClobClient instance."""
        if self._client is None:
            raise RuntimeError("Auth not initialized. Call initialize() first.")
        return self._client

    def get_creds(self) -> Optional[Any]:
        """Get the derived API credentials."""
        return self._api_creds
