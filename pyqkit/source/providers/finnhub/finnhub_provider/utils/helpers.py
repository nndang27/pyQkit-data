"""Finnhub HTTP client with built-in token-bucket rate limiting (60 req/min)."""

import asyncio
import os
import time
from typing import Any

import aiohttp

FINNHUB_BASE = "https://finnhub.io/api/v1"
_REQUESTS_PER_MINUTE = 60


def get_token(credentials: dict[str, str] | None) -> str:
    token = (credentials or {}).get("finnhub_api_key") or os.environ.get("FINNHUB_API_KEY", "")
    if not token:
        raise ValueError(
            "Finnhub API key not found. Set FINNHUB_API_KEY env var "
            "or pass credentials={'finnhub_api_key': '<key>'}."
        )
    return token


class _TokenBucket:
    """Replenishes tokens at rate/60 per second; capacity = rate."""

    def __init__(self, rate: int = _REQUESTS_PER_MINUTE) -> None:
        self._rate = rate
        self._tokens = float(rate)
        self._last_refill = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            elapsed = now - self._last_refill
            self._tokens = min(
                float(self._rate),
                self._tokens + elapsed * self._rate / 60.0,
            )
            self._last_refill = now
            if self._tokens < 1:
                wait = (1.0 - self._tokens) * 60.0 / self._rate
                await asyncio.sleep(wait)
                self._tokens = 0.0
            else:
                self._tokens -= 1.0


# Module-level singleton — shared across all fetchers in this process
_bucket = _TokenBucket()


async def finnhub_get(path: str, params: dict[str, Any], credentials: dict[str, str] | None = None) -> Any:
    """Rate-limited GET to Finnhub REST API. Returns parsed JSON."""
    await _bucket.acquire()
    token = get_token(credentials)
    url = f"{FINNHUB_BASE}{path}"
    params = {**params, "token": token}
    timeout = aiohttp.ClientTimeout(total=10)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        async with session.get(url, params=params) as resp:
            resp.raise_for_status()
            return await resp.json()
