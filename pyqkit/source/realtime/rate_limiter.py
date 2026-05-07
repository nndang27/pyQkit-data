"""Async token-bucket rate limiter."""

import asyncio
import time


class TokenBucket:
    """Replenishes `rate` tokens per minute; max capacity = rate.

    Usage:
        bucket = TokenBucket(rate=60)   # 60 req/min
        await bucket.acquire()          # blocks until a token is available
    """

    def __init__(self, rate: float) -> None:
        self._rate = rate
        self._tokens = rate
        self._last = time.monotonic()
        self._lock = asyncio.Lock()

    async def acquire(self) -> None:
        async with self._lock:
            now = time.monotonic()
            self._tokens = min(
                self._rate,
                self._tokens + (now - self._last) * self._rate / 60.0,
            )
            self._last = now
            if self._tokens < 1:
                wait = (1.0 - self._tokens) * 60.0 / self._rate
                await asyncio.sleep(wait)
                self._tokens = 0.0
            else:
                self._tokens -= 1.0
