from __future__ import annotations

import json
import time

import pytest


def test_tick_message_roundtrip() -> None:
    from dangdatastream.bus.kafka_bus import TickMessage

    msg = TickMessage(
        type="tick.equities",
        version=1,
        ts_ingest=int(time.time()),
        ts_event=1710000000,
        source="finnhub",
        instrument_id="AAPL",
        payload={"price": 123.45, "change": 0.1},
        trace_id="t-1",
        event_id="AAPL:1710000000:finnhub",
    )

    raw = msg.to_bytes()
    decoded = TickMessage.from_dict(json.loads(raw.decode("utf-8")))

    assert decoded.type == msg.type
    assert decoded.version == msg.version
    assert decoded.instrument_id == "AAPL"
    assert decoded.payload["price"] == 123.45
    assert decoded.event_id == msg.event_id


def test_tick_message_backward_compat_flat_dict() -> None:
    """Older skeleton format: {symbol, price, timestamp, ...} should still parse."""
    from dangdatastream.bus.kafka_bus import TickMessage

    flat = {
        "symbol": "aapl",
        "price": 10.0,
        "timestamp": 1710000000,
        "source": "poll",
        "change": 1.0,
        "change_percent": 2.0,
        "high": 11.0,
        "low": 9.0,
        "open": 9.5,
        "prev_close": 9.0,
    }

    msg = TickMessage.from_dict(flat)
    assert msg.instrument_id == "AAPL"
    assert msg.ts_event == 1710000000
    assert msg.payload["price"] == 10.0
    assert msg.type == "tick.equities"


@pytest.mark.parametrize(
    "mode,expected",
    [
        ("symbol", "ticks.equities.AAPL"),
        ("asset_class", "ticks.equities"),
    ],
)
def test_topic_for_equity_tick_modes(monkeypatch: pytest.MonkeyPatch, mode: str, expected: str) -> None:
    from dangdatastream.bus.kafka_bus import KafkaBusConfig, topic_for_equity_tick

    monkeypatch.setenv("TICK_TOPIC_MODE", mode)
    monkeypatch.setenv("TICK_ASSET_TOPIC", "ticks.equities")

    cfg = KafkaBusConfig()
    assert topic_for_equity_tick("aapl", cfg) == expected

