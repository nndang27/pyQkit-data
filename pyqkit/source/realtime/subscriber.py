"""Finnhub real-time manager — unified WebSocket + polling."""

from __future__ import annotations

import asyncio
import logging
import os
from collections import defaultdict
from typing import Callable

from .poller import FinnhubPoller, QuoteSnapshot
from .ws_client import FinnhubWSClient

log = logging.getLogger(__name__)

QuoteCallback = Callable[[QuoteSnapshot], None]


class FinnhubRealtimeManager:
    def __init__(
        self,
        api_key: str | None = None,
        interval: float = 60.0,
        rate_limit: int = 60,
    ) -> None:
        key = api_key or os.environ.get("FINNHUB_API_KEY", "")
        if not key:
            raise ValueError("FINNHUB_API_KEY not set.")

        self._callbacks: dict[str, list[QuoteCallback]] = defaultdict(list)
        self._ws = FinnhubWSClient(api_key=key, on_trade=self._on_ws_trade)
        self._poller = FinnhubPoller(api_key=key, interval=interval, rate_limit=rate_limit)
        self._running = False

    def subscribe(self, symbol: str, callback: QuoteCallback) -> None:
        symbol = symbol.upper()
        self._callbacks[symbol].append(callback)
        asyncio.create_task(self._route_symbol(symbol))

    async def start(self) -> None:
        if self._running:
            return
        self._running = True

        await self._ws.start()
        await self._poller.start()

        for symbol in list(self._callbacks.keys()):
            await self._route_symbol(symbol)

    async def stop(self) -> None:
        self._running = False
        await self._ws.stop()
        await self._poller.stop()

    async def _route_symbol(self, symbol: str) -> None:
        if self._ws.can_add:
            ok = await self._ws.subscribe(symbol)
            if ok:
                return
        self._poller.subscribe(symbol, self._dispatch)

    def _on_ws_trade(self, snap: QuoteSnapshot) -> None:
        self._dispatch(snap)

    def _dispatch(self, snap: QuoteSnapshot) -> None:
        for cb in list(self._callbacks.get(snap.symbol, [])):
            try:
                cb(snap)
            except Exception as exc:
                log.warning("Callback error for %s: %s", snap.symbol, exc)

