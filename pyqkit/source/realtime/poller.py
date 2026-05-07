"""Finnhub polling loop — fetches /quote for a rotating list of symbols.

Interval is fully configurable:
    FinnhubPoller(api_key, interval=10)      # poll each symbol every ~10s
    FinnhubPoller(api_key, interval=600)     # poll each symbol every ~10min

How rotation works
------------------
The poller loops over all subscribed symbols one at a time, spacing each
call by `min_call_gap` seconds (derived from the 60 req/min rate limit).
`interval` is the *target* time between two consecutive calls for the
*same symbol* — the poller auto-adjusts if there are too many symbols to
honour the target within the rate limit.

Example: 30 symbols, interval=10s, rate=60/min (1/sec gap)
  → full rotation takes max(30*1, 10) = 30s  (each symbol gets ~30s cadence)

Example: 5 symbols, interval=60s
  → poller waits 60/5 = 12s between calls (well inside rate limit)
"""

import asyncio
import os
from collections import defaultdict
from dataclasses import dataclass, field
from typing import Callable

import aiohttp

from .rate_limiter import TokenBucket

FINNHUB_QUOTE_URL = "https://finnhub.io/api/v1/quote"
_DEFAULT_RATE = 60  # req/min


@dataclass
class QuoteSnapshot:
    symbol: str
    price: float
    change: float | None = None
    change_percent: float | None = None
    high: float | None = None
    low: float | None = None
    open: float | None = None
    prev_close: float | None = None
    timestamp: int | None = None   # Unix seconds UTC
    source: str = "poll"


QuoteCallback = Callable[[QuoteSnapshot], None]


class FinnhubPoller:
    """Polls Finnhub /quote for a rotating symbol list.

    Parameters
    ----------
    api_key : str
        Finnhub API key. Falls back to FINNHUB_API_KEY env var.
    interval : float
        Target refresh interval *per symbol* in seconds.
        The poller will respect the rate limit regardless of this value.
    rate_limit : int
        Max requests per minute (default 60 for free tier).
    """

    def __init__(
        self,
        api_key: str | None = None,
        interval: float = 60.0,
        rate_limit: int = _DEFAULT_RATE,
    ) -> None:
        self._api_key = api_key or os.environ.get("FINNHUB_API_KEY", "")
        if not self._api_key:
            raise ValueError("FINNHUB_API_KEY not set.")
        self.interval = interval
        self._bucket = TokenBucket(rate=rate_limit)
        self._callbacks: dict[str, list[QuoteCallback]] = defaultdict(list)
        self._task: asyncio.Task | None = None
        self._running = False

    # ── Public API ────────────────────────────────────────────────────────────

    def subscribe(self, symbol: str, callback: QuoteCallback) -> None:
        """Add a callback for `symbol`. Multiple callbacks per symbol OK."""
        self._callbacks[symbol.upper()].append(callback)

    def unsubscribe(self, symbol: str) -> None:
        """Remove all callbacks for `symbol`."""
        self._callbacks.pop(symbol.upper(), None)

    @property
    def symbols(self) -> list[str]:
        return list(self._callbacks.keys())

    async def start(self) -> None:
        """Start the polling loop (non-blocking — runs as background task)."""
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._loop(), name="finnhub-poller")

    async def stop(self) -> None:
        """Stop the polling loop and wait for it to finish."""
        self._running = False
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    # ── Internal loop ─────────────────────────────────────────────────────────

    async def _loop(self) -> None:
        min_gap = 60.0 / _DEFAULT_RATE  # seconds between any two calls

        async with aiohttp.ClientSession() as session:
            while self._running:
                symbols = list(self._callbacks.keys())
                if not symbols:
                    await asyncio.sleep(1)
                    continue

                # Time budget per symbol so the full cycle honours `interval`
                per_symbol_wait = max(min_gap, self.interval / max(len(symbols), 1))

                for symbol in symbols:
                    if not self._running:
                        break
                    await self._bucket.acquire()
                    snapshot = await self._fetch(session, symbol)
                    if snapshot:
                        for cb in list(self._callbacks.get(symbol, [])):
                            try:
                                cb(snapshot)
                            except Exception:  # noqa: BLE001
                                pass
                    # Sleep the remaining budget after the HTTP call
                    await asyncio.sleep(max(0, per_symbol_wait - min_gap))

    async def _fetch(self, session: aiohttp.ClientSession, symbol: str) -> QuoteSnapshot | None:
        try:
            params = {"symbol": symbol, "token": self._api_key}
            async with session.get(
                FINNHUB_QUOTE_URL,
                params=params,
                timeout=aiohttp.ClientTimeout(total=8),
            ) as resp:
                if resp.status != 200:
                    return None
                data = await resp.json()
                if not data or data.get("c", 0) == 0:
                    return None
                return QuoteSnapshot(
                    symbol=symbol,
                    price=data["c"],
                    change=data.get("d"),
                    change_percent=data.get("dp"),
                    high=data.get("h"),
                    low=data.get("l"),
                    open=data.get("o"),
                    prev_close=data.get("pc"),
                    timestamp=data.get("t"),
                    source="poll",
                )
        except Exception:  # noqa: BLE001
            return None
