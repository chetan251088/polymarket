"""
Polymarket event-page client.
Fetches a btc-updown event page and extracts "Price to Beat".
"""

import asyncio
import html
import os
import re
import shutil
import tempfile
from dataclasses import dataclass
from contextlib import suppress
from typing import Optional, Any

import aiohttp
import orjson

from utils.http_client import create_tcp_connector


@dataclass
class PriceToBeatFetchResult:
    """Result of event-page reference extraction."""
    ok: bool
    price: float = 0.0
    source: str = ""
    url: str = ""
    event_epoch: int = 0
    error: str = ""


class PolymarketEventPageClient:
    """Fetch and parse Polymarket event pages for window reference price."""

    _DEFAULT_TIMEOUT_SECONDS = 8.0
    _DEFAULT_RETRIES = 2
    _DEFAULT_BROWSER_TIMEOUT_SECONDS = 45.0

    def __init__(
        self,
        timeout_seconds: float = _DEFAULT_TIMEOUT_SECONDS,
        max_retries: int = _DEFAULT_RETRIES,
        browser_fallback_enabled: bool = True,
        browser_timeout_seconds: float = _DEFAULT_BROWSER_TIMEOUT_SECONDS,
        browser_path: str = "",
    ):
        self._timeout_seconds = max(1.0, float(timeout_seconds))
        self._max_retries = max(0, int(max_retries))
        self._browser_fallback_enabled = bool(browser_fallback_enabled)
        self._browser_timeout_seconds = max(5.0, float(browser_timeout_seconds))
        self._browser_path = self._resolve_browser_path(browser_path)
        self._session: Optional[aiohttp.ClientSession] = None

    async def _ensure_session(self):
        if self._session is None or self._session.closed:
            connector = create_tcp_connector()
            headers = {
                "User-Agent": (
                    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) "
                    "AppleWebKit/537.36 (KHTML, like Gecko) "
                    "Chrome/125.0.0.0 Safari/537.36"
                ),
                "Accept": "text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
                "Accept-Language": "en-US,en;q=0.9",
                "Cache-Control": "no-cache",
                "Pragma": "no-cache",
            }
            self._session = aiohttp.ClientSession(
                connector=connector,
                timeout=aiohttp.ClientTimeout(total=self._timeout_seconds, connect=4),
                headers=headers,
            )

    async def close(self):
        if self._session and not self._session.closed:
            await self._session.close()

    @staticmethod
    def _normalize_event_url(event_slug_or_url: str) -> str:
        raw = (event_slug_or_url or "").strip()
        if not raw:
            return ""
        if raw.startswith("https://") or raw.startswith("http://"):
            return raw
        slug = raw
        if slug.startswith("/event/"):
            slug = slug[7:]
        if slug.startswith("event/"):
            slug = slug[6:]
        return f"https://polymarket.com/event/{slug}"

    @staticmethod
    def _resolve_browser_path(configured_path: str = "") -> str:
        explicit = (configured_path or "").strip() or os.getenv("WEB_REFERENCE_BROWSER_PATH", "").strip()
        if explicit and os.path.exists(explicit):
            return explicit

        candidates = [
            r"C:\Program Files\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
            r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
            r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
            "google-chrome",
            "chromium-browser",
            "chromium",
            "msedge",
        ]
        for candidate in candidates:
            if os.path.isabs(candidate):
                if os.path.exists(candidate):
                    return candidate
            else:
                resolved = shutil.which(candidate)
                if resolved:
                    return resolved
        return ""

    @staticmethod
    def _looks_like_connectivity_error(error: str) -> bool:
        text = (error or "").lower()
        needles = (
            "connection timeout",
            "timeout to host",
            "cannot connect to host",
            "could not contact dns servers",
            "forcibly closed",
            "connection reset",
            "ssl",
            "clientconnect",
        )
        return any(needle in text for needle in needles)

    async def _fetch_page_with_headless_browser(self, url: str) -> tuple[str, str]:
        if not self._browser_fallback_enabled:
            return "", "browser_fallback_disabled"
        if not self._browser_path:
            return "", "browser_binary_not_found"

        profile_dir = tempfile.mkdtemp(prefix="pm_headless_profile_")
        cmd = [
            self._browser_path,
            "--headless=new",
            "--disable-gpu",
            "--no-first-run",
            "--no-default-browser-check",
            f"--user-data-dir={profile_dir}",
            "--dump-dom",
            url,
        ]
        if os.getenv("WEB_REFERENCE_BROWSER_DISABLE_SANDBOX", "false").strip().lower() == "true":
            cmd.append("--no-sandbox")

        try:
            try:
                process = await asyncio.create_subprocess_exec(
                    *cmd,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                )
            except Exception as e:
                return "", f"browser_spawn_failed:{e}"

            try:
                stdout, stderr = await asyncio.wait_for(
                    process.communicate(),
                    timeout=self._browser_timeout_seconds,
                )
            except asyncio.TimeoutError:
                with suppress(ProcessLookupError):
                    process.kill()
                with suppress(Exception):
                    await process.communicate()
                return "", "browser_timeout"

            if process.returncode != 0:
                err = stderr.decode("utf-8", errors="ignore").strip()
                first_line = err.splitlines()[0].strip() if err else ""
                if first_line:
                    return "", f"browser_rc_{process.returncode}:{first_line[:120]}"
                return "", f"browser_rc_{process.returncode}"

            body = stdout.decode("utf-8", errors="ignore")
            if len(body.strip()) < 256:
                return "", "browser_empty_dom"
            return body, ""
        finally:
            with suppress(Exception):
                shutil.rmtree(profile_dir, ignore_errors=True)

    @staticmethod
    def _parse_float(value: Any) -> float:
        if value is None:
            return 0.0
        if isinstance(value, (int, float)):
            v = float(value)
            return v if v > 0 else 0.0
        if isinstance(value, str):
            cleaned = value.strip().replace("$", "").replace(",", "")
            if not cleaned:
                return 0.0
            try:
                v = float(cleaned)
                return v if v > 0 else 0.0
            except ValueError:
                return 0.0
        return 0.0

    @staticmethod
    def _is_plausible_btc_price(value: float) -> bool:
        v = float(value or 0.0)
        # Guardrail: reject timestamps/ids while keeping wide BTC ranges.
        return 1_000.0 <= v <= 5_000_000.0

    @staticmethod
    def _normalize_epoch(value: Any) -> int:
        if value is None:
            return 0
        try:
            ts = float(value)
        except (TypeError, ValueError):
            return 0
        if ts > 1e12:
            ts /= 1000.0
        return int(ts)

    @staticmethod
    def _extract_event_epoch_from_html(page_html: str) -> int:
        canonical = re.search(
            r'rel=["\']canonical["\'][^>]+href=["\'][^"\']*btc-updown-5m-(\d{10,13})',
            page_html,
            flags=re.IGNORECASE,
        )
        if canonical:
            return PolymarketEventPageClient._normalize_epoch(canonical.group(1))

        slug_match = re.search(
            r"btc-updown-5m-(\d{10,13})",
            page_html,
            flags=re.IGNORECASE,
        )
        if slug_match:
            return PolymarketEventPageClient._normalize_epoch(slug_match.group(1))
        return 0

    @staticmethod
    def _score_candidate(key_lower: str, path_lower: str) -> int:
        score = 0
        semantic_match = False
        if key_lower in {"pricetobeat", "price_to_beat"}:
            score += 300
            semantic_match = True
        elif key_lower in {"targetprice", "target_price"}:
            score += 220
            semantic_match = True
        elif key_lower in {"referenceprice", "reference_price"}:
            score += 210
            semantic_match = True
        elif key_lower in {"startprice", "start_price", "openprice", "open_price"}:
            score += 170
            semantic_match = True
        elif "price" in key_lower and any(k in key_lower for k in ("beat", "target", "reference", "start", "open")):
            score += 130
            semantic_match = True

        if "price_to_beat" in path_lower or "pricetobeat" in path_lower:
            score += 200
            semantic_match = True
        if "target" in path_lower:
            score += 80
            semantic_match = True
        if "reference" in path_lower:
            score += 80
            semantic_match = True
        if "start" in path_lower and "price" in path_lower:
            score += 60
            semantic_match = True
        if "openprice" in path_lower or "open_price" in path_lower:
            score += 60
            semantic_match = True
        if not semantic_match:
            return -1
        if any(x in path_lower for x in ("pageprops", "event", "market")):
            score += 20
        if "outcomeprices" in path_lower or "orderbook" in path_lower:
            score -= 120
        return score

    def _collect_json_price_candidates(self, payload: Any, path: tuple[str, ...], out: list[tuple[int, float, str]]):
        if isinstance(payload, dict):
            for key, value in payload.items():
                key_lower = str(key).lower()
                child_path = path + (key_lower,)
                child_path_lower = ".".join(child_path)

                parsed = self._parse_float(value)
                if self._is_plausible_btc_price(parsed):
                    score = self._score_candidate(key_lower, child_path_lower)
                    if score > 0:
                        out.append((score, parsed, child_path_lower))

                if isinstance(value, (dict, list)):
                    self._collect_json_price_candidates(value, child_path, out)
                elif isinstance(value, str) and value and value[0] in "[{":
                    try:
                        nested = orjson.loads(value)
                    except Exception:
                        nested = None
                    if nested is not None:
                        self._collect_json_price_candidates(nested, child_path, out)
            return

        if isinstance(payload, list):
            for idx, item in enumerate(payload):
                self._collect_json_price_candidates(item, path + (str(idx),), out)

    def _extract_price_from_next_data(self, page_html: str) -> tuple[float, str]:
        next_data_match = re.search(
            r'<script[^>]*id=["\']__NEXT_DATA__["\'][^>]*>(.*?)</script>',
            page_html,
            flags=re.IGNORECASE | re.DOTALL,
        )
        if not next_data_match:
            return 0.0, ""

        try:
            payload = orjson.loads(next_data_match.group(1))
        except Exception:
            return 0.0, ""

        candidates: list[tuple[int, float, str]] = []
        self._collect_json_price_candidates(payload, tuple(), candidates)
        if not candidates:
            return 0.0, ""

        candidates.sort(key=lambda row: row[0], reverse=True)
        _, price, path = candidates[0]
        return price, f"next_data:{path}"

    def _extract_price_from_html_labels(self, page_html: str) -> tuple[float, str]:
        patterns = [
            (
                r"price\s*to\s*beat</[^>]*>\s*<[^>]*>\s*\$\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)",
                "label:price_to_beat_rendered",
            ),
            (
                r"PRICE\s*TO\s*BEAT[\s\S]{0,500}?\$\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)",
                "label:price_to_beat",
            ),
            (
                r'"priceToBeat"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?',
                "json:priceToBeat",
            ),
            (
                r'"price_to_beat"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?',
                "json:price_to_beat",
            ),
            (
                r'"targetPrice"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?',
                "json:targetPrice",
            ),
            (
                r'"referencePrice"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?',
                "json:referencePrice",
            ),
            (
                r'"startPrice"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?',
                "json:startPrice",
            ),
        ]
        for pattern, source in patterns:
            match = re.search(pattern, page_html, flags=re.IGNORECASE)
            if not match:
                continue
            price = self._parse_float(match.group(1))
            if self._is_plausible_btc_price(price):
                return price, source
        return 0.0, ""

    def _extract_price_to_beat(self, page_html: str) -> tuple[float, str]:
        text = html.unescape(page_html)

        price, source = self._extract_price_from_html_labels(text)
        if price > 0:
            return price, source

        price, source = self._extract_price_from_next_data(text)
        if price > 0:
            return price, source

        return 0.0, ""

    async def _fetch_page_with_curl(self, url: str) -> tuple[str, str]:
        """Fetch page HTML using curl — bypasses some Cloudflare blocks."""
        curl_path = shutil.which("curl")
        if not curl_path:
            return "", "curl_not_found"

        cmd = [
            curl_path,
            "-s", "-L",
            "--max-time", str(int(self._timeout_seconds + 5)),
            "--connect-timeout", "6",
            "-H", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
            "-H", "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
            "-H", "Accept-Language: en-US,en;q=0.9",
            url,
        ]
        try:
            process = await asyncio.create_subprocess_exec(
                *cmd,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
            )
        except Exception as e:
            return "", f"curl_spawn_failed:{e}"

        try:
            stdout, stderr = await asyncio.wait_for(
                process.communicate(),
                timeout=self._timeout_seconds + 10,
            )
        except asyncio.TimeoutError:
            with suppress(ProcessLookupError):
                process.kill()
            with suppress(Exception):
                await process.communicate()
            return "", "curl_timeout"

        if process.returncode != 0:
            err = stderr.decode("utf-8", errors="ignore").strip()
            first_line = err.splitlines()[0].strip() if err else ""
            return "", f"curl_rc_{process.returncode}:{first_line[:120]}" if first_line else f"curl_rc_{process.returncode}"

        body = stdout.decode("utf-8", errors="ignore")
        if len(body.strip()) < 256:
            return "", "curl_empty_response"
        return body, ""

    def _try_extract(self, body: str, expected: int, url: str, source_prefix: str) -> PriceToBeatFetchResult | None:
        """Try to extract price-to-beat from HTML body. Returns result or None."""
        observed_epoch = self._extract_event_epoch_from_html(body)
        if expected > 0 and observed_epoch > 0 and abs(observed_epoch - expected) > 5:
            return PriceToBeatFetchResult(
                ok=False,
                error=f"event_epoch_mismatch expected={expected} got={observed_epoch}",
                url=url,
                event_epoch=observed_epoch,
            )
        price, source = self._extract_price_to_beat(body)
        if price > 0:
            tag = f"{source_prefix}:{source}" if source_prefix else source
            return PriceToBeatFetchResult(
                ok=True, price=price, source=tag, url=url, event_epoch=observed_epoch,
            )
        return None

    async def fetch_price_to_beat(self, event_slug_or_url: str, expected_epoch: int = 0) -> PriceToBeatFetchResult:
        """Fetch price-to-beat from an event page.

        Order: headless browser → curl → aiohttp.
        Cloudflare blocks Python HTTP clients for polymarket.com, so the
        browser / curl paths are attempted first.
        """
        url = self._normalize_event_url(event_slug_or_url)
        if not url:
            return PriceToBeatFetchResult(ok=False, error="empty_event_url")

        expected = self._normalize_epoch(expected_epoch)
        errors: list[str] = []

        # ── 1. Headless Chrome / Edge (most reliable for Cloudflare) ──
        if self._browser_fallback_enabled and self._browser_path:
            body, browser_error = await self._fetch_page_with_headless_browser(url)
            if body:
                result = self._try_extract(body, expected, url, "browser_dom")
                if result is not None:
                    return result
                errors.append("browser_price_not_found")
            else:
                errors.append(browser_error or "browser_failed")

        # ── 2. curl (often passes Cloudflare with proper headers) ──
        body, curl_error = await self._fetch_page_with_curl(url)
        if body:
            result = self._try_extract(body, expected, url, "curl")
            if result is not None:
                return result
            errors.append("curl_price_not_found")
        else:
            errors.append(curl_error or "curl_failed")

        # ── 3. aiohttp (last resort — usually blocked by Cloudflare) ──
        await self._ensure_session()
        for attempt in range(self._max_retries + 1):
            try:
                async with self._session.get(url, allow_redirects=True) as resp:
                    if resp.status != 200:
                        errors.append(f"http_{resp.status}")
                        if attempt < self._max_retries:
                            await asyncio.sleep(0.4 * (2 ** attempt))
                            continue
                        break

                    body = await resp.text(errors="ignore")
                    result = self._try_extract(body, expected, url, "")
                    if result is not None:
                        return result
                    errors.append("aiohttp_price_not_found")
                    if attempt < self._max_retries:
                        await asyncio.sleep(0.4 * (2 ** attempt))
                        continue
                    break
            except Exception as e:
                errors.append(str(e).strip() or e.__class__.__name__ or "aiohttp_request_failed")
                if attempt < self._max_retries:
                    await asyncio.sleep(0.4 * (2 ** attempt))
                    continue

        combined_error = "; ".join(errors) if errors else "all_methods_failed"
        return PriceToBeatFetchResult(ok=False, error=combined_error, url=url)
