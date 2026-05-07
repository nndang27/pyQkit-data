"""Minimal consumer that prints TickMessage events from Kafka."""

from __future__ import annotations

import os
from collections import OrderedDict
from datetime import datetime, timezone
from typing import Iterable

try:
    from dotenv import load_dotenv  # type: ignore

    load_dotenv()
except Exception:
    pass

from dangdatastream.bus.kafka_bus import KafkaTickConsumer, TickMessage, topic_for_equity_tick


def _symbols_from_env() -> list[str]:
    raw = os.environ.get("CONSUMER_SYMBOLS", os.environ.get("PRODUCER_SYMBOLS", "AAPL,MSFT"))
    return [s.strip().upper() for s in raw.split(",") if s.strip()]


def _topics_for_symbols(symbols: Iterable[str]) -> list[str]:
    return [topic_for_equity_tick(sym) for sym in symbols]


def _format_ts(ts: int | None) -> str:
    if ts is None:
        return "-"
    return datetime.fromtimestamp(ts, tz=timezone.utc).isoformat()


class EventIdDeduper:
    def __init__(self, max_size: int = 100_000) -> None:
        self._max_size = max(1, max_size)
        self._seen: "OrderedDict[str, None]" = OrderedDict()

    def seen(self, event_id: str) -> bool:
        if event_id in self._seen:
            self._seen.move_to_end(event_id)
            return True
        self._seen[event_id] = None
        if len(self._seen) > self._max_size:
            self._seen.popitem(last=False)
        return False


def handle_tick(msg: TickMessage) -> None:
    payload = msg.payload or {}
    ts_str = _format_ts(msg.ts_event)
    print(
        f"[{ts_str}] {msg.instrument_id} price={payload.get('price')} "
        f"chg={payload.get('change')} chg%={payload.get('change_percent')} src={msg.source} "
        f"event_id={msg.event_id}"
    )


def main() -> None:
    symbols = _symbols_from_env()
    topics = _topics_for_symbols(symbols)
    deduper = EventIdDeduper(max_size=int(os.environ.get("DEDUP_MAX_SIZE", "100000")))

    def handler(msg: TickMessage) -> None:
        if msg.event_id and deduper.seen(msg.event_id):
            return
        handle_tick(msg)

    consumer = KafkaTickConsumer(
        topics=topics,
        group_id=os.environ.get("KAFKA_GROUP_ID", "trade_service-ticks-consumer"),
        auto_offset_reset=os.environ.get("KAFKA_AUTO_OFFSET_RESET", "latest"),
    )
    consumer.poll_n(handler, n=10_000_000, max_seconds=10**9)  # "forever"


if __name__ == "__main__":
    main()

