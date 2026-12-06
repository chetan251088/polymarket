"""Test Chrome with virtual-time-budget to allow JS execution before DOM dump.
Also try Chrome DevTools Protocol via --print-to-pdf=NUL --run-all-compositor-stages-before-draw."""
import asyncio
import os
import re
import shutil
import tempfile
import time
from contextlib import suppress


def resolve_browser_path() -> str:
    candidates = [
        r"C:\Program Files\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files (x86)\Google\Chrome\Application\chrome.exe",
        r"C:\Program Files\Microsoft\Edge\Application\msedge.exe",
        r"C:\Program Files (x86)\Microsoft\Edge\Application\msedge.exe",
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    return ""


async def run_chrome_with_js_wait(url: str) -> tuple[str, str]:
    """Use Chrome headless with virtual-time-budget to allow JS execution."""
    browser = resolve_browser_path()
    if not browser:
        return "", "no browser"

    profile_dir = tempfile.mkdtemp(prefix="pm_vt_")
    cmd = [
        browser,
        "--headless=new",
        "--disable-gpu",
        "--no-first-run",
        "--no-default-browser-check",
        f"--user-data-dir={profile_dir}",
        "--virtual-time-budget=10000",  # 10s of simulated time for JS
        "--dump-dom",
        url,
    ]

    try:
        proc = await asyncio.create_subprocess_exec(
            *cmd,
            stdout=asyncio.subprocess.PIPE,
            stderr=asyncio.subprocess.PIPE,
        )
        stdout, stderr = await asyncio.wait_for(proc.communicate(), timeout=60)
    except asyncio.TimeoutError:
        return "", "timeout"
    except Exception as e:
        return "", str(e)
    finally:
        with suppress(Exception):
            shutil.rmtree(profile_dir, ignore_errors=True)

    if proc.returncode != 0:
        err = stderr.decode("utf-8", errors="ignore")[:300]
        return "", f"rc={proc.returncode}: {err}"

    body = stdout.decode("utf-8", errors="ignore")
    return body, ""


async def main():
    url = "https://polymarket.com/event/btc-updown-5m-1771381800"
    print(f"Testing with virtual-time-budget: {url}")
    print("=" * 60)

    t0 = time.perf_counter()
    body, err = await run_chrome_with_js_wait(url)
    elapsed = time.perf_counter() - t0

    if not body:
        print(f"Failed: {err} [{elapsed:.1f}s]")
        return

    print(f"Got {len(body)} chars in {elapsed:.1f}s")

    # Save for inspection
    out = os.path.join(os.path.dirname(__file__), "dump_vt.html")
    with open(out, "w", encoding="utf-8") as f:
        f.write(body)
    print(f"Saved to: {out}")

    # Search for price-related content
    keywords = [
        "price to beat", "priceToBeat", "price_to_beat",
        "targetPrice", "referencePrice", "startPrice",
        "__NEXT_DATA__", "chainlink", "96,", "95,", "97,",
    ]
    for kw in keywords:
        occurrences = body.lower().count(kw.lower())
        if occurrences > 0:
            idx = body.lower().find(kw.lower())
            ctx = body[max(0, idx - 30):idx + len(kw) + 100]
            print(f"\n  Found '{kw}' x{occurrences} at pos {idx}:")
            print(f"    ...{ctx[:200]}...")


if __name__ == "__main__":
    asyncio.run(main())
