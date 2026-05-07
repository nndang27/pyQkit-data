"""High-level public API for end users.

This module is intentionally lightweight: it provides simple helpers for:
- one-shot quotes (get_quote)
- historical bars (get_historical)
- real-time streaming (stream_realtime)

The heavier producer/bus/consumer architecture remains available under subpackages.
"""

from __future__ import annotations

import asyncio
import os
import time
from dataclasses import dataclass
from typing import Any, Callable, Optional

import aiohttp

from dangdatastream.source.realtime import FinnhubRealtimeManager, QuoteSnapshot


@dataclass(frozen=True)
class Quote:
    symbol: str
    price: float
    ts_event: Optional[int]
    provider: str
    raw: dict[str, Any] | None = None


async def _finnhub_quote(symbol: str, api_key: str) -> Quote:
    url = "https://finnhub.io/api/v1/quote"
    params = {"symbol": symbol.upper(), "token": api_key}
    async with aiohttp.ClientSession() as session:
        async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=8)) as resp:
            if resp.status != 200:
                raise RuntimeError(f"Finnhub quote failed: HTTP {resp.status}")
            data = await resp.json()
            if not data or data.get("c", 0) == 0:
                raise RuntimeError("Finnhub quote returned empty/zero price")
            return Quote(
                symbol=symbol.upper(),
                price=float(data["c"]),
                ts_event=data.get("t"),
                provider="finnhub",
                raw=data,
            )


async def _finnhub_poll_stream(
    *,
    symbol: str,
    api_key: str,
    duration_seconds: int,
    refresh_seconds: float,
    on_update: Callable[[Quote], None],
) -> None:
    """Poll Finnhub /quote every refresh_seconds for duration_seconds."""
    url = "https://finnhub.io/api/v1/quote"
    params = {"symbol": symbol.upper(), "token": api_key}
    end = time.time() + duration_seconds
    count = 0
    debug = os.environ.get("DDS_DEBUG", "").strip() in {"1", "true", "True", "yes", "y"}

    async with aiohttp.ClientSession() as session:
        if debug:
            print(f"[DDS_DEBUG] finnhub poll start symbol={symbol} refresh={refresh_seconds}s duration={duration_seconds}s", flush=True)
        while time.time() < end:
            if debug:
                print("[DDS_DEBUG] requesting /quote ...", flush=True)
            async with session.get(url, params=params, timeout=aiohttp.ClientTimeout(total=8)) as resp:
                if resp.status != 200:
                    text = await resp.text()
                    raise RuntimeError(f"Finnhub quote failed: HTTP {resp.status} body={text[:200]}")
                data = await resp.json()
                if not data or data.get("c", 0) == 0:
                    raise RuntimeError("Finnhub quote returned empty/zero price")
                on_update(
                    Quote(
                        symbol=symbol.upper(),
                        price=float(data["c"]),
                        ts_event=data.get("t"),
                        provider="finnhub",
                        raw=data,
                    )
                )
                count += 1
            await asyncio.sleep(refresh_seconds)

    if count == 0:
        raise RuntimeError("No updates produced during stream (unexpected). Set DDS_DEBUG=1 to debug.")


def _yfinance_quote(symbol: str) -> Quote:
    try:
        import yfinance as yf  # type: ignore
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(
            "yfinance is not installed. Install with: pip install 'dangdatastream[providers]'"
        ) from exc

    t = yf.Ticker(symbol)
    # Different yfinance versions expose different fields; try robust fallbacks.
    info = getattr(t, "fast_info", None) or getattr(t, "info", {}) or {}
    price = info.get("last_price") or info.get("lastPrice") or info.get("regularMarketPrice")
    if price is None:
        # Last resort: use history last close
        hist = t.history(period="1d", interval="1m")
        if hist is None or hist.empty:
            raise RuntimeError("yfinance returned no data")
        price = float(hist["Close"].iloc[-1])

    return Quote(
        symbol=symbol.upper(),
        price=float(price),
        ts_event=int(time.time()),
        provider="yfinance",
        raw={"fast_info_or_info": info},
    )


def get_quote(symbol: str, provider: str = "finnhub", api_key: str | None = None) -> Quote:
    """Get a one-shot quote.

    Providers:
    - finnhub: requires api_key or FINNHUB_API_KEY env var
    - yfinance: no api key required (best-effort)
    """
    provider = provider.lower().strip()
    if provider == "finnhub":
        key = api_key or os.environ.get("FINNHUB_API_KEY", "")
        if not key:
            raise RuntimeError("Missing FINNHUB_API_KEY (set env var or pass api_key=...)")
        return asyncio.run(_finnhub_quote(symbol, key))
    if provider == "yfinance":
        return _yfinance_quote(symbol)
    raise ValueError(f"Unknown provider: {provider}")


def get_historical(
    symbol: str,
    provider: str = "yfinance",
    period: str = "5d",
    interval: str = "1m",
) -> Any:
    """Get historical OHLCV bars.

    Returns a pandas DataFrame for yfinance.
    """
    provider = provider.lower().strip()
    if provider != "yfinance":
        raise ValueError("Historical is currently implemented for yfinance only.")

    try:
        import yfinance as yf  # type: ignore
    except Exception as exc:  # noqa: BLE001
        raise RuntimeError(
            "yfinance is not installed. Install with: pip install 'dangdatastream[providers]'"
        ) from exc

    df = yf.Ticker(symbol).history(period=period, interval=interval)
    return df


def stream_realtime(
    *,
    provider: str,
    symbol: str,
    duration_seconds: int,
    refresh_seconds: float = 2.0,
    api_key: str | None = None,
    on_update: Callable[[Quote], None] | None = None,
    finnhub_mode: str | None = None,
) -> None:
    """Stream real-time quotes to stdout (or to a callback).

    - finnhub: uses FinnhubRealtimeManager (WS + polling)
    - yfinance: uses periodic get_quote calls
    """
    provider = provider.lower().strip()
    symbol = symbol.upper().strip()
    duration_seconds = max(1, int(duration_seconds))
    refresh_seconds = max(0.5, float(refresh_seconds))

    on_update = on_update or (lambda q: print(q, flush=True))

    if provider == "finnhub":
        key = api_key or os.environ.get("FINNHUB_API_KEY", "")
        if not key:
            raise RuntimeError("Missing FINNHUB_API_KEY (set env var or pass api_key=...)")

        mode = (finnhub_mode or os.environ.get("FINNHUB_REALTIME_MODE", "poll")).lower().strip()

        if mode == "ws":
            # WebSocket trade stream is lowest latency, but may be silent when markets are closed.
            async def _run_ws() -> None:
                mgr = FinnhubRealtimeManager(api_key=key, interval=refresh_seconds)

                def _cb(snap: QuoteSnapshot) -> None:
                    on_update(
                        Quote(
                            symbol=snap.symbol.upper(),
                            price=float(snap.price),
                            ts_event=snap.timestamp,
                            provider="finnhub",
                            raw={
                                "change": snap.change,
                                "change_percent": snap.change_percent,
                                "high": snap.high,
                                "low": snap.low,
                                "open": snap.open,
                                "prev_close": snap.prev_close,
                                "source": snap.source,
                            },
                        )
                    )

                mgr.subscribe(symbol, _cb)
                await mgr.start()
                try:
                    await asyncio.sleep(duration_seconds)
                finally:
                    await mgr.stop()

            asyncio.run(_run_ws())
            return

        # Default: poll finnhub /quote periodically so user always sees updates.
        asyncio.run(
            _finnhub_poll_stream(
                symbol=symbol,
                api_key=key,
                duration_seconds=duration_seconds,
                refresh_seconds=refresh_seconds,
                on_update=on_update,
            )
        )
        return

    if provider == "yfinance":
        end = time.time() + duration_seconds
        while time.time() < end:
            q = get_quote(symbol, provider="yfinance")
            on_update(q)
            time.sleep(refresh_seconds)
        return

    raise ValueError(f"Unknown provider: {provider}")

