from __future__ import annotations

import json
import time
from dataclasses import dataclass
from typing import Any, Optional

import pytest


@dataclass
class _FakeKafkaError:
    code_value: int

    def code(self) -> int:
        return self.code_value


class _FakeMessage:
    def __init__(
        self,
        *,
        topic: str,
        partition: int,
        offset: int,
        value: bytes,
        error: Optional[_FakeKafkaError] = None,
    ) -> None:
        self._topic = topic
        self._partition = partition
        self._offset = offset
        self._value = value
        self._error = error

    def topic(self) -> str:
        return self._topic

    def partition(self) -> int:
        return self._partition

    def offset(self) -> int:
        return self._offset

    def value(self) -> bytes:
        return self._value

    def error(self) -> Optional[_FakeKafkaError]:
        return self._error


class _FakeConsumer:
    def __init__(self, messages: list[_FakeMessage | None]) -> None:
        self._messages = list(messages)
        self.commits: list[dict[str, Any]] = []
        self.subscriptions: list[list[str]] = []
        self.closed = False

    def subscribe(self, topics: list[str]) -> None:
        self.subscriptions.append(list(topics))

    def poll(self, _timeout: float):
        if self._messages:
            return self._messages.pop(0)
        return None

    def commit(self, message=None, asynchronous: bool = False) -> None:
        self.commits.append({"message": message, "asynchronous": asynchronous})

    def close(self) -> None:
        self.closed = True


class _FakeProducer:
    def __init__(self, *, raise_buffererror_first_n: int = 0) -> None:
        self.raise_buffererror_first_n = raise_buffererror_first_n
        self.produced: list[dict[str, Any]] = []
        self.polled = 0
        self.flushed = 0

    def produce(self, *, topic: str, key: Any, value: bytes, callback=None) -> None:
        if self.raise_buffererror_first_n > 0:
            self.raise_buffererror_first_n -= 1
            raise BufferError("queue full")
        self.produced.append({"topic": topic, "key": key, "value": value})
        if callback:
            callback(None, None)

    def poll(self, _timeout: float) -> None:
        self.polled += 1

    def flush(self, _timeout: float | None = None) -> None:
        self.flushed += 1


def test_kafka_tick_producer_handles_buffererror(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unit test: producer backpressure loop should recover from BufferError."""
    import dangdatastream.bus.kafka_bus as kb

    fake = _FakeProducer(raise_buffererror_first_n=2)

    # Patch the `Producer` constructor used in KafkaTickProducer.__init__
    monkeypatch.setattr(kb, "Producer", lambda _cfg: fake)

    p = kb.KafkaTickProducer(config=kb.KafkaBusConfig())
    msg = kb.TickMessage(
        type="tick.equities",
        version=1,
        ts_ingest=int(time.time()),
        ts_event=1710000000,
        source="poll",
        instrument_id="AAPL",
        payload={"price": 1.0},
        event_id="AAPL:1710000000:poll",
    )
    p.publish(msg)

    assert len(fake.produced) == 1
    assert fake.polled >= 1  # should poll while backing off


def test_kafka_tick_consumer_retries_then_commits(monkeypatch: pytest.MonkeyPatch) -> None:
    """Unit test: consumer retries handler failures and commits after success."""
    import dangdatastream.bus.kafka_bus as kb

    # Patch Producer used for DLQ inside KafkaTickConsumer
    dlq_fake = _FakeProducer()
    monkeypatch.setattr(kb, "Producer", lambda _cfg: dlq_fake)

    # Create a valid message value
    envelope = kb.TickMessage(
        type="tick.equities",
        version=1,
        ts_ingest=int(time.time()),
        ts_event=1710000000,
        source="poll",
        instrument_id="AAPL",
        payload={"price": 1.0},
        event_id="AAPL:1710000000:poll",
    )
    raw = envelope.to_bytes()

    m = _FakeMessage(topic="ticks.equities.AAPL", partition=0, offset=5, value=raw)

    # Simulate redelivery of the same message: first poll fails handler, second poll succeeds.
    fake_consumer = _FakeConsumer([m, m, None])

    # Instantiate KafkaTickConsumer (will call subscribe), then replace internal consumer.
    c = kb.KafkaTickConsumer(topics=["ticks.equities.AAPL"], group_id="g1", auto_offset_reset="latest")
    c._consumer = fake_consumer  # type: ignore[attr-defined]

    calls = {"n": 0}

    def handler(_msg: kb.TickMessage) -> None:
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("transient")

    handled = c.poll_n(handler, n=1, max_seconds=2, commit_every_n=1, max_attempts=3, retry_backoff_seconds=0)
    assert handled == 1
    assert calls["n"] == 2  # retried once

    # Should have committed at least once (after success and/or final commit)
    assert len(fake_consumer.commits) >= 1

    # Should not have produced to DLQ for transient one-time error
    assert dlq_fake.produced == []


def test_kafka_tick_consumer_sends_to_dlq_on_decode_error(monkeypatch: pytest.MonkeyPatch) -> None:
    import dangdatastream.bus.kafka_bus as kb

    dlq_fake = _FakeProducer()
    monkeypatch.setattr(kb, "Producer", lambda _cfg: dlq_fake)

    bad = _FakeMessage(topic="ticks.equities.AAPL", partition=0, offset=1, value=b"{not json")
    fake_consumer = _FakeConsumer([bad, None])

    c = kb.KafkaTickConsumer(topics=["ticks.equities.AAPL"], group_id="g1", auto_offset_reset="latest")
    c._consumer = fake_consumer  # type: ignore[attr-defined]

    def handler(_msg: kb.TickMessage) -> None:
        raise AssertionError("Handler should not be called for decode errors")

    handled = c.poll_n(handler, n=1, max_seconds=0.5, commit_every_n=1)
    assert handled == 0
    assert len(dlq_fake.produced) == 1
    payload = json.loads(dlq_fake.produced[0]["value"].decode("utf-8"))
    assert payload["error"] == "decode_error"

