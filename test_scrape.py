"""Standalone test: verify price-to-beat scraping via curl and headless browser.
No pip packages required — uses only stdlib + subprocess calls.
"""
import asyncio
import os
import re
import shutil
import sys
import tempfile
import time
from contextlib import suppress


# ── Browser path resolution (copied from event_page_client.py) ──
def resolve_browser_path() -> str:
    candidates = [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
        "google-chrome", "chromium-browser", "chromium", "msedge",
    ]
    for c in candidates:
        if os.path.isabs(c):
            if os.path.exists(c):
                return c
        else:
            resolved = shutil.which(c)
            if resolved:
                return resolved
    return ""


# ── Price extraction (simplified) ──
def extract_price(html_body: str) -> tuple[float, str]:
    """Extract price-to-beat from HTML using regex patterns."""
    patterns = [
        (r"price\s*to\s*beat</[^>]*>\s*<[^>]*>\s*\$\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)", "label:price_to_beat_rendered"),
        (r"PRICE\s*TO\s*BEAT[\s\S]{0,500}?\$\s*([0-9][0-9,]*(?:\.[0-9]{1,2})?)", "label:price_to_beat"),
        (r'"priceToBeat"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?', "json:priceToBeat"),
        (r'"price_to_beat"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?', "json:price_to_beat"),
        (r'"targetPrice"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?', "json:targetPrice"),
        (r'"referencePrice"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?', "json:referencePrice"),
        (r'"startPrice"\s*:\s*"?([0-9][0-9,]*(?:\.[0-9]{1,6})?)"?', "json:startPrice"),
    ]
    for pattern, source in patterns:
        m = re.search(pattern, html_body, flags=re.IGNORECASE)
        if m:
            try:
                val = float(m.group(1).replace(",", ""))
                if 1000 <= val <= 5_000_000:
                    return val, source
            except ValueError:
                pass
    return 0.0, ""


async def fetch_with_curl(url: str) -> tuple[str, str]:
    curl_path = shutil.which("curl")
    if not curl_path:
        return "", "curl_not_found"
    cmd = [
        curl_path, "-s", "-L",
        "--max-time", "15", "--connect-timeout", "6",
        "-H", "User-Agent: Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/125.0.0.0 Safari/537.36",
        "-H", "Accept: text/html,application/xhtml+xml,application/xml;q=0.9,*/*;q=0.8",
        "-H", "Accept-Language: en-US,en;q=0.9",
        url,
    ]
    try:
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=25)
    except asyncio.TimeoutError:
        return "", "curl_timeout"
    except Exception as e:
        return "", f"curl_error:{e}"
    if proc.returncode != 0:
        return "", f"curl_rc_{proc.returncode}"
    body = stdout.decode("utf-8", errors="ignore")
    return (body, "") if len(body.strip()) > 256 else ("", "curl_empty")


async def fetch_with_browser(url: str, browser_path: str) -> tuple[str, str]:
    if not browser_path:
        return "", "browser_not_found"
    profile_dir = tempfile.mkdtemp(prefix="pm_test_")
    cmd = [
        browser_path, "--headless=new", "--disable-gpu",
        "--no-first-run", "--no-default-browser-check",
        f"--user-data-dir={profile_dir}", "--dump-dom", url,
    ]
    try:
        proc = await asyncio.create_subprocess_exec(*cmd, stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=30)
    except asyncio.TimeoutError:
        return "", "browser_timeout"
    except Exception as e:
        return "", f"browser_error:{e}"
    finally:
        with suppress(Exception):
            shutil.rmtree(profile_dir, ignore_errors=True)
    if proc.returncode != 0:
        return "", f"browser_rc_{proc.returncode}"
    body = stdout.decode("utf-8", errors="ignore")
    return (body, "") if len(body.strip()) > 256 else ("", "browser_empty_dom")


async def main():
    test_slug = "btc-updown-5m-1771381800"
    url = f"https://polymarket.com/event/{test_slug}"
    print(f"Testing: {url}")
    print("=" * 60)

    browser_path = resolve_browser_path()
    print(f"Browser: {browser_path or 'NOT FOUND'}")
    print(f"Curl:    {shutil.which('curl') or 'NOT FOUND'}")
    print()

    # Test 1: Headless Browser
    print("── Test 1: Headless Browser ──")
    t0 = time.perf_counter()
    body, err = await fetch_with_browser(url, browser_path)
    elapsed = time.perf_counter() - t0
    if body:
        price, source = extract_price(body)
        if price > 0:
            print(f"  ✓ Price to beat: ${price:,.2f} (source={source}) [{elapsed:.1f}s]")
        else:
            print(f"  ✗ Got HTML ({len(body)} chars) but price not found [{elapsed:.1f}s]")
            # Show a snippet to debug
            snippet = body[:500]
            print(f"  Snippet: {snippet[:200]}...")
    else:
        print(f"  ✗ Failed: {err} [{elapsed:.1f}s]")
    print()

    # Test 2: curl
    print("── Test 2: curl ──")
    t0 = time.perf_counter()
    body, err = await fetch_with_curl(url)
    elapsed = time.perf_counter() - t0
    if body:
        price, source = extract_price(body)
        if price > 0:
            print(f"  ✓ Price to beat: ${price:,.2f} (source={source}) [{elapsed:.1f}s]")
        else:
            print(f"  ✗ Got HTML ({len(body)} chars) but price not found [{elapsed:.1f}s]")
            snippet = body[:500]
            print(f"  Snippet: {snippet[:200]}...")
    else:
        print(f"  ✗ Failed: {err} [{elapsed:.1f}s]")

    print()
    print("Done.")


if __name__ == "__main__":
    asyncio.run(main())
