"""Finnhub-based real-time producer (SOURCE → Kafka BUS)."""

from __future__ import annotations

import asyncio
import os
import time
from typing import Iterable

try:
    from dotenv import load_dotenv  # type: ignore

    load_dotenv()
except Exception:
    pass

from dangdatastream.bus import KafkaTickProducer, TickMessage
from dangdatastream.source.realtime import FinnhubRealtimeManager, QuoteSnapshot


def _symbols_from_env() -> list[str]:
    raw = os.environ.get("PRODUCER_SYMBOLS", "AAPL,MSFT")
    return [s.strip().upper() for s in raw.split(",") if s.strip()]


def snapshot_to_tick_message(snap: QuoteSnapshot) -> TickMessage:
    symbol = snap.symbol.upper()
    ts_event = snap.timestamp
    ts_ingest = int(time.time())

    payload = {
        "price": snap.price,
        "change": snap.change,
        "change_percent": snap.change_percent,
        "high": snap.high,
        "low": snap.low,
        "open": snap.open,
        "prev_close": snap.prev_close,
    }
    event_id = f"{symbol}:{ts_event}:{snap.source}"

    return TickMessage(
        type="tick.equities",
        version=1,
        ts_ingest=ts_ingest,
        ts_event=ts_event,
        source=snap.source,
        instrument_id=symbol,
        payload=payload,
        trace_id=None,
        event_id=event_id,
    )


async def run_realtime_producer(symbols: Iterable[str] | None = None, interval: float = 10.0) -> None:
    symbols = list(symbols or _symbols_from_env())
    if not symbols:
        raise ValueError("No symbols configured for producer.")

    producer = KafkaTickProducer()
    mgr = FinnhubRealtimeManager(interval=interval)

    def on_quote(snap: QuoteSnapshot) -> None:
        msg = snapshot_to_tick_message(snap)
        producer.publish(msg)

    for sym in symbols:
        mgr.subscribe(sym, on_quote)

    await mgr.start()
    try:
        while True:
            await asyncio.sleep(5)
            producer.poll_delivery_callbacks()
    finally:
        await mgr.stop()
        producer.flush()


def main() -> None:
    asyncio.run(run_realtime_producer())


if __name__ == "__main__":
    main()

