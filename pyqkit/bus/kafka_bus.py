from __future__ import annotations

# NOTE: This file is intentionally kept in sync with `data_service/bus/kafka_bus.py`.
# The `dangdatastream` package is the pip-installable version.

import json
import os
import time
from dataclasses import dataclass, field
from typing import Any, Callable, Iterable, Optional

from confluent_kafka import Consumer, KafkaException, Producer


@dataclass(frozen=True)
class KafkaBusConfig:
    bootstrap_servers: str = field(default_factory=lambda: os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"))
    client_id: str = field(default_factory=lambda: os.environ.get("KAFKA_CLIENT_ID", "trade_service-data_service"))
    security_protocol: str = field(default_factory=lambda: os.environ.get("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT"))
    tick_topic_mode: str = field(default_factory=lambda: os.environ.get("TICK_TOPIC_MODE", "symbol"))  # symbol|asset_class
    tick_asset_topic: str = field(default_factory=lambda: os.environ.get("TICK_ASSET_TOPIC", "ticks.equities"))


@dataclass(frozen=True)
class TickMessage:
    type: str
    version: int
    ts_ingest: int
    ts_event: Optional[int]
    source: str
    instrument_id: str
    payload: dict[str, Any]
    trace_id: Optional[str] = None
    event_id: Optional[str] = None

    def to_bytes(self) -> bytes:
        envelope = {
            "type": self.type,
            "version": self.version,
            "ts_ingest": self.ts_ingest,
            "ts_event": self.ts_event,
            "source": self.source,
            "instrument_id": self.instrument_id,
            "payload": self.payload,
            "trace_id": self.trace_id,
            "event_id": self.event_id,
        }
        return json.dumps(envelope, separators=(",", ":"), ensure_ascii=False).encode("utf-8")

    @classmethod
    def from_dict(cls, d: dict[str, Any]) -> "TickMessage":
        if "payload" not in d and "symbol" in d and "price" in d:
            payload = {
                "price": d.get("price"),
                "change": d.get("change"),
                "change_percent": d.get("change_percent"),
                "high": d.get("high"),
                "low": d.get("low"),
                "open": d.get("open"),
                "prev_close": d.get("prev_close"),
            }
            ts_event = d.get("timestamp")
            symbol = str(d.get("symbol")).upper()
            return cls(
                type="tick.equities",
                version=1,
                ts_ingest=int(time.time()),
                ts_event=ts_event,
                source=str(d.get("source", "unknown")),
                instrument_id=symbol,
                payload=payload,
                trace_id=None,
                event_id=f"{symbol}:{ts_event}:{d.get('source', 'unknown')}",
            )

        return cls(
            type=str(d["type"]),
            version=int(d.get("version", 1)),
            ts_ingest=int(d.get("ts_ingest", time.time())),
            ts_event=d.get("ts_event"),
            source=str(d.get("source", "unknown")),
            instrument_id=str(d.get("instrument_id") or d.get("symbol") or "").upper(),
            payload=dict(d.get("payload") or {}),
            trace_id=d.get("trace_id"),
            event_id=d.get("event_id"),
        )


def topic_for_equity_tick(symbol: str, config: Optional[KafkaBusConfig] = None) -> str:
    cfg = config or KafkaBusConfig()
    symbol_u = symbol.upper()
    if cfg.tick_topic_mode == "asset_class":
        return cfg.tick_asset_topic
    return f"ticks.equities.{symbol_u}"


def dlq_topic_for(topic: str) -> str:
    return f"dlq.{topic}"


class KafkaTickProducer:
    def __init__(self, config: Optional[KafkaBusConfig] = None) -> None:
        self._config = config or KafkaBusConfig()

        linger_ms = int(os.environ.get("PRODUCER_LINGER_MS", "20"))
        batch_size = int(os.environ.get("PRODUCER_BATCH_SIZE_BYTES", "65536"))
        compression_type = os.environ.get("PRODUCER_COMPRESSION_TYPE", "lz4")
        queue_buffering_max_kbytes = int(os.environ.get("PRODUCER_QUEUE_BUFFERING_MAX_KBYTES", "1048576"))
        poll_every_n = int(os.environ.get("PRODUCER_POLL_EVERY_N", "1000"))
        max_in_flight = int(os.environ.get("PRODUCER_MAX_IN_FLIGHT", "5"))

        self._poll_every_n = max(1, poll_every_n)
        self._messages_since_poll = 0
        self._delivery_errors = 0

        self._producer = Producer(
            {
                "bootstrap.servers": self._config.bootstrap_servers,
                "client.id": self._config.client_id,
                "security.protocol": self._config.security_protocol,
                "enable.idempotence": True,
                "acks": "all",
                "retries": int(os.environ.get("PRODUCER_RETRIES", "100000")),
                "max.in.flight.requests.per.connection": max_in_flight,
                "delivery.timeout.ms": int(os.environ.get("PRODUCER_DELIVERY_TIMEOUT_MS", "120000")),
                "linger.ms": linger_ms,
                "batch.size": batch_size,
                "compression.type": compression_type,
                "queue.buffering.max.kbytes": queue_buffering_max_kbytes,
            }
        )

    def poll_delivery_callbacks(self) -> None:
        self._producer.poll(0)

    def publish(self, msg: TickMessage) -> None:
        """Gửi TickMessage vào topic tự động theo tên symbol (ticks.equities.*)."""
        topic = topic_for_equity_tick(msg.instrument_id, self._config)
        self.publish_to(topic, msg)

    def publish_to(self, topic: str, msg: TickMessage) -> None:
        """Gửi TickMessage vào một topic bất kỳ do caller chỉ định.

        Dùng khi topic không theo quy tắc ticks.equities.* — ví dụ bars.1m.AAPL.
        Toàn bộ logic retry, buffer, delivery callback giống hệt publish().
        """
        key = msg.instrument_id.upper().encode("utf-8")

        def _delivery_cb(err, _kmsg) -> None:
            if err is not None:
                self._delivery_errors += 1

        backoff_s = float(os.environ.get("PRODUCER_BACKOFF_SEC", "0.01"))
        max_spin = int(os.environ.get("PRODUCER_MAX_SPIN", "2000"))
        spins = 0
        while True:
            try:
                self._producer.produce(topic=topic, key=key, value=msg.to_bytes(), callback=_delivery_cb)
                break
            except BufferError:
                spins += 1
                if spins >= max_spin:
                    self.poll_delivery_callbacks()
                    return
                self.poll_delivery_callbacks()
                time.sleep(backoff_s)
                continue

        self._messages_since_poll += 1
        if self._messages_since_poll >= self._poll_every_n:
            self.poll_delivery_callbacks()
            self._messages_since_poll = 0

    def flush(self, timeout: float | None = None) -> None:
        self._producer.flush(timeout)


TickHandler = Callable[[TickMessage], None]


class KafkaTickConsumer:
    def __init__(
        self,
        topics: Iterable[str],
        group_id: str = "trade_service-ticks-consumer",
        config: Optional[KafkaBusConfig] = None,
        auto_offset_reset: str = "latest",
    ) -> None:
        self._config = config or KafkaBusConfig()
        self._consumer = Consumer(
            {
                "bootstrap.servers": self._config.bootstrap_servers,
                "group.id": group_id,
                "enable.auto.commit": False,
                "auto.offset.reset": auto_offset_reset,
                "security.protocol": self._config.security_protocol,
                "client.id": self._config.client_id,
            }
        )
        self._consumer.subscribe(list(topics))

        self._dlq_producer = Producer(
            {
                "bootstrap.servers": self._config.bootstrap_servers,
                "client.id": f"{self._config.client_id}-dlq",
                "security.protocol": self._config.security_protocol,
            }
        )

    def _decode(self, raw_value: bytes) -> Optional[TickMessage]:
        try:
            data = json.loads(raw_value.decode("utf-8"))
            return TickMessage.from_dict(data)
        except Exception:
            return None

    def _produce_dlq(self, topic: str, raw_value: bytes | None, error: str, attempt: int) -> None:
        try:
            payload = {
                "failed_topic": topic,
                "error": error,
                "attempt": attempt,
                "raw_value": raw_value.decode("utf-8", errors="replace") if raw_value else None,
            }
            dlq_topic = dlq_topic_for(topic)
            self._dlq_producer.produce(
                topic=dlq_topic,
                key=None,
                value=json.dumps(payload, separators=(",", ":"), ensure_ascii=False).encode("utf-8"),
            )
            self._dlq_producer.poll(0)
        except Exception:
            pass

    def poll_n(
        self,
        handler: TickHandler,
        n: int,
        *,
        timeout: float = 1.0,
        max_seconds: float = 30.0,
        commit_every_n: int = 100,
        max_attempts: int = 3,
        retry_backoff_seconds: float = 0.2,
    ) -> int:
        n = max(0, n)
        if n == 0:
            return 0

        deadline = time.time() + max(0.1, max_seconds)
        handled = 0

        def _counting_handler(msg: TickMessage) -> None:
            nonlocal handled
            handler(msg)
            handled += 1

        commit_every_n = max(1, commit_every_n)
        max_attempts = max(1, max_attempts)
        attempts: dict[tuple[str, int, int], int] = {}
        processed_since_commit = 0

        try:
            while handled < n and time.time() < deadline:
                msg = self._consumer.poll(timeout)
                if msg is None:
                    continue
                if msg.error():
                    if msg.error().code() != KafkaException._PARTITION_EOF:
                        continue
                    continue

                raw_value = msg.value()
                decoded = self._decode(raw_value)
                if decoded is None:
                    self._produce_dlq(msg.topic(), raw_value, "decode_error", attempt=1)
                    self._consumer.commit(message=msg, asynchronous=False)
                    continue

                id_key = (msg.topic(), msg.partition(), msg.offset())
                try:
                    _counting_handler(decoded)
                    processed_since_commit += 1
                    attempts.pop(id_key, None)

                    if processed_since_commit >= commit_every_n:
                        self._consumer.commit(asynchronous=False)
                        processed_since_commit = 0
                except Exception as exc:  # noqa: BLE001
                    attempt = attempts.get(id_key, 0) + 1
                    attempts[id_key] = attempt
                    if attempt >= max_attempts:
                        self._produce_dlq(msg.topic(), raw_value, str(exc), attempt=attempt)
                        self._consumer.commit(message=msg, asynchronous=False)
                        attempts.pop(id_key, None)
                        processed_since_commit = 0
                    else:
                        time.sleep(retry_backoff_seconds)
                        continue
        finally:
            try:
                self._consumer.commit(asynchronous=False)
            except Exception:
                pass

        return handled

