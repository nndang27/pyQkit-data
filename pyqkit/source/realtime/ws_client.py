"""Finnhub WebSocket client — real-time trade stream.

Free tier: up to 50 symbols subscribed simultaneously.
WS URL   : wss://ws.finnhub.io?token=<api_key>

Message format received:
  {"type": "trade", "data": [{"s": "AAPL", "p": 150.0, "v": 100, "t": 1234567890000, "c": [...]}]}

Each trade event is converted to a QuoteSnapshot and passed to `on_trade`.
"""

import asyncio
import json
import logging
import os
from typing import Callable

from .poller import QuoteSnapshot

log = logging.getLogger(__name__)

WS_URL = "wss://ws.finnhub.io"
MAX_SYMBOLS = 50
_RECONNECT_DELAY = 5   # seconds before reconnect attempt


QuoteCallback = Callable[[QuoteSnapshot], None]


class FinnhubWSClient:
    """WebSocket client for Finnhub real-time trade feed.

    Parameters
    ----------
    api_key : str
        Finnhub API key. Falls back to FINNHUB_API_KEY env var.
    on_trade : QuoteCallback
        Called for every trade event received.
    on_error : Callable[[Exception], None] | None
        Optional error hook.
    """

    def __init__(
        self,
        api_key: str | None = None,
        on_trade: QuoteCallback | None = None,
        on_error: Callable[[Exception], None] | None = None,
    ) -> None:
        self._api_key = api_key or os.environ.get("FINNHUB_API_KEY", "")
        if not self._api_key:
            raise ValueError("FINNHUB_API_KEY not set.")
        self._on_trade = on_trade
        self._on_error = on_error
        self._subscribed: set[str] = set()
        self._ws = None
        self._task: asyncio.Task | None = None
        self._running = False

    # ── Public API ────────────────────────────────────────────────────────────

    @property
    def symbol_count(self) -> int:
        return len(self._subscribed)

    @property
    def can_add(self) -> bool:
        return self.symbol_count < MAX_SYMBOLS

    async def subscribe(self, symbol: str) -> bool:
        """Subscribe to real-time trades for `symbol`. Returns False if at limit."""
        symbol = symbol.upper()
        if symbol in self._subscribed:
            return True
        if not self.can_add:
            return False
        self._subscribed.add(symbol)
        if self._ws and not self._ws.closed:
            await self._send({"type": "subscribe", "symbol": symbol})
        return True

    async def unsubscribe(self, symbol: str) -> None:
        symbol = symbol.upper()
        self._subscribed.discard(symbol)
        if self._ws and not self._ws.closed:
            await self._send({"type": "unsubscribe", "symbol": symbol})

    async def start(self) -> None:
        """Start the WS listen loop as a background task."""
        if self._running:
            return
        self._running = True
        self._task = asyncio.create_task(self._run(), name="finnhub-ws")

    async def stop(self) -> None:
        """Disconnect and stop."""
        self._running = False
        if self._ws and not self._ws.closed:
            await self._ws.close()
        if self._task:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None

    # ── Internal ──────────────────────────────────────────────────────────────

    async def _send(self, msg: dict) -> None:
        try:
            await self._ws.send_str(json.dumps(msg))
        except Exception as exc:
            log.warning("WS send error: %s", exc)

    async def _run(self) -> None:
        import aiohttp

        url = f"{WS_URL}?token={self._api_key}"
        while self._running:
            try:
                async with aiohttp.ClientSession() as session:
                    async with session.ws_connect(url, heartbeat=30) as ws:
                        self._ws = ws
                        log.info("Finnhub WS connected.")
                        # Re-subscribe all symbols after (re)connect
                        for sym in list(self._subscribed):
                            await self._send({"type": "subscribe", "symbol": sym})
                        await self._listen(ws)
            except asyncio.CancelledError:
                break
            except Exception as exc:
                if self._on_error:
                    self._on_error(exc)
                log.warning("Finnhub WS error: %s — reconnecting in %ds", exc, _RECONNECT_DELAY)
                if self._running:
                    await asyncio.sleep(_RECONNECT_DELAY)
        log.info("Finnhub WS stopped.")

    async def _listen(self, ws) -> None:
        async for msg in ws:
            if not self._running:
                break
            import aiohttp
            if msg.type == aiohttp.WSMsgType.TEXT:
                self._handle(msg.data)
            elif msg.type in (aiohttp.WSMsgType.ERROR, aiohttp.WSMsgType.CLOSE):
                break

    def _handle(self, raw: str) -> None:
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return

        if payload.get("type") != "trade":
            return

        for trade in payload.get("data", []):
            snapshot = QuoteSnapshot(
                symbol=trade.get("s", ""),
                price=trade.get("p", 0.0),
                # WS trades don't carry change/high/low — leave as None
                timestamp=trade.get("t"),   # milliseconds epoch
                source="ws",
            )
            if self._on_trade and snapshot.symbol:
                try:
                    self._on_trade(snapshot)
                except Exception:  # noqa: BLE001
                    pass
