## Mục tiêu tài liệu này

Tài liệu này giải thích **toàn bộ phần code Producer – Bus – Consumer** trong `data_service/` (hiện tại), theo tinh thần kiến trúc đã mô tả trong `CLAUDE.md`:

- **SOURCE**: nơi “lấy dữ liệu từ vendor” và chuẩn hoá về object nội bộ (ở repo bạn là `QuoteSnapshot`).
- **PRODUCER**: “cầu nối” giữa SOURCE và BUS: nhận event từ SOURCE → đóng gói chuẩn → publish lên BUS.
- **BUS**: “bưu điện trung tâm” (Kafka) giữ và phân phối message theo topic.
- **CONSUMER**: subscribe message từ BUS → xử lý (hiện tại: in ra console, có retry + DLQ).

> Lưu ý scope: Serving layer / Speed layer / Batch layer / Failover router để sau (đúng theo yêu cầu của bạn).

---

## 1) Các khái niệm cần hiểu (rất quan trọng)

### 1.1 Producer / Consumer là gì?

- **Producer**: phần mềm **tạo ra message** và gửi vào BUS.
- **Consumer**: phần mềm **đọc message** từ BUS và xử lý.

Điểm mấu chốt: Producer không cần biết ai đang đọc; Consumer không cần biết dữ liệu đến từ vendor nào.

### 1.2 Streaming Bus (Kafka) là gì?

Kafka là một hệ thống message/event streaming:

- Producer **publish** message vào **topic**
- Consumer **subscribe** topic và nhận message
- Kafka giữ message một thời gian (retention) để consumer có thể đọc lại

### 1.3 Topic, Partition, Key

- **Topic**: “ngăn thư”, ví dụ: `ticks.equities.AAPL`
- **Partition**: topic được chia thành nhiều phần để tăng throughput.
- **Key**: dùng để quyết định message vào partition nào. Nếu key = `AAPL`, Kafka sẽ đảm bảo **thứ tự message cho AAPL** trong cùng partition (tính theo key).

### 1.4 Semantics: at-least-once / at-most-once / exactly-once

Trong code hiện tại chúng ta dùng hướng **at-least-once** (phổ biến nhất):

- Consumer chỉ **commit offset** sau khi xử lý thành công → nếu crash trước commit có thể xử lý lại message (duplicate).
- Để chống duplicate, downstream thường phải **idempotent** (dedup theo event_id).

### 1.5 DLQ (Dead Letter Queue) là gì?

DLQ là topic chứa message “xấu”:

- decode lỗi / schema lỗi / xử lý fail quá nhiều lần
- thay vì để consumer crash hoặc retry vô hạn, ta **đẩy qua DLQ** để điều tra sau.

### 1.6 “Envelope message contract” là gì?

Trong production, message nên có “phong bì” (envelope) để:

- biết message loại gì, version mấy
- có timestamp event/ingest
- có instrument_id để route và dedup
- payload chứa dữ liệu thực

Envelope giúp hệ thống tiến hoá schema mà không phá consumer.

---

## 2) SOURCE trong repo bạn nằm ở đâu?

### 2.1 Realtime SOURCE: `data_service/dangdatastream/source/realtime/`

Các file chính:

- `dangdatastream/source/realtime/poller.py`: định nghĩa `QuoteSnapshot` và class `FinnhubPoller` (poll REST /quote).
- `dangdatastream/source/realtime/ws_client.py`: websocket client, map trade event → `QuoteSnapshot`.
- `dangdatastream/source/realtime/subscriber.py`: `FinnhubRealtimeManager` hợp nhất WS + poll, gọi callback mỗi khi có `QuoteSnapshot`.

Điểm mấu chốt: `FinnhubRealtimeManager` **chưa publish lên Kafka**. Nó chỉ “đẩy event vào callback”.

Producer của bạn sẽ “bắt callback” này và publish lên bus.

---

## 3) Cấu trúc code Producer – Bus – Consumer hiện tại

Trong `data_service/dangdatastream/` có 3 package chính:

- `dangdatastream/bus/`     : implement Kafka bus + message contract
- `dangdatastream/producer/`: lấy `QuoteSnapshot` từ SOURCE và publish lên Kafka
- `dangdatastream/consumer/`: subscribe Kafka và xử lý

---

## 4) Chi tiết từng file trong `dangdatastream/bus/`

### 4.1 `data_service/dangdatastream/bus/__init__.py`

Mục đích:

- Là “cổng” export các class chính để file khác import gọn:
  - `KafkaBusConfig`
  - `KafkaTickProducer`
  - `KafkaTickConsumer`
  - `TickMessage`

Ý nghĩa:

- Giúp code producer/consumer không cần import sâu `dangdatastream.bus.kafka_bus`.

### 4.2 `data_service/dangdatastream/bus/kafka_bus.py`

Đây là file quan trọng nhất của lớp BUS. Nó giải quyết các requirement thực tế:

- **High-throughput producer**: batching + compression + idempotence + backpressure
- **At-least-once consumer**: manual commit + retry + DLQ
- **Message contract**: envelope `{type, version, ts_ingest, ts_event, source, instrument_id, payload, trace_id, event_id}`

#### 4.2.1 `KafkaBusConfig`

```python
@dataclass(frozen=True)
class KafkaBusConfig:
    bootstrap_servers: str = ...
    client_id: str = ...
    security_protocol: str = ...
    tick_topic_mode: str = ...  # symbol|asset_class
    tick_asset_topic: str = ...
```

Mục đích:

- Gom cấu hình Kafka ở 1 chỗ.
- Cho phép chọn chiến lược topic:
  - `symbol`: `ticks.equities.AAPL` (dễ hiểu, match ví dụ trong `CLAUDE.md`)
  - `asset_class`: `ticks.equities` (production-like hơn, ít topic hơn)

Requirement giải quyết:

- **Cấu hình runtime** qua env (chuyển môi trường dễ).

#### 4.2.2 `TickMessage` (envelope)

```python
@dataclass(frozen=True)
class TickMessage:
    type: str
    version: int
    ts_ingest: int
    ts_event: Optional[int]
    source: str
    instrument_id: str
    payload: dict[str, Any]
    trace_id: Optional[str]
    event_id: Optional[str]
```

Mục đích:

- Chuẩn hoá message gửi đi.
- Cho phép schema evolve (tăng `version`).
- Hỗ trợ dedup và tracing.

Các hàm:

- `to_bytes()`: serialize envelope → bytes (hiện dùng JSON).
- `from_dict()`: parse từ dict, có **backward-compat** với format cũ (flat fields).

Requirement giải quyết:

- **Message contract / schema versioning** (ở mức “không có schema registry”).

#### 4.2.3 `topic_for_equity_tick(symbol, config)`

Mục đích:

- Map instrument_id/symbol → topic name theo config.
- Nếu `TICK_TOPIC_MODE=asset_class` thì topic cố định `ticks.equities`.

Requirement giải quyết:

- Chuẩn naming topic, dễ đổi chiến lược mà không sửa producer/consumer.

#### 4.2.4 `dlq_topic_for(topic)`

Mục đích:

- DLQ topic naming convention: `dlq.<original-topic>`

#### 4.2.5 `KafkaTickProducer`

Mục đích:

- Publish `TickMessage` lên Kafka theo cấu hình hiệu năng tốt hơn.

Điểm chính trong `__init_`_:

- **Batching**: `linger.ms`, `batch.size`
- **Compression**: `compression.type` (default `lz4`)
- **Idempotence**: `enable.idempotence=True`, `acks=all`, retries lớn
- **Backpressure**: `queue.buffering.max.kbytes`

Các hàm:

- `publish(msg)`: non-blocking produce, bắt `BufferError` (queue full) rồi `poll()` + backoff.
- `poll_delivery_callbacks()`: bắt buộc để callback delivery chạy (cơ chế librdkafka).
- `flush()`: dồn message gửi hết (chỉ nên dùng khi shutdown/điểm đồng bộ).

Requirement giải quyết:

- “Producer xịn” phần lớn checklist:
  - batching, compression, async produce, idempotent, buffer/backpressure.

Chưa giải quyết (để sau):

- Protobuf/Avro + Schema Registry.

#### 4.2.6 `KafkaTickConsumer`

Mục đích:

- Consume `TickMessage` theo **at-least-once**.
- Có **retry policy** và **DLQ**.

Điểm chính:

- `enable.auto.commit=False`: commit thủ công.
- Có `_dlq_producer`: publish error record sang `dlq.<topic>`.

Các hàm:

- `_decode(raw_value)`: parse JSON → `TickMessage` (có backward-compat).
- `_produce_dlq(...)`: gửi sang DLQ với payload có `failed_topic`, `error`, `attempt`, `raw_value`.
- `poll_forever(handler, ...)`:
  - poll message
  - decode fail → DLQ + commit message (skip)
  - handler fail → retry tới `max_attempts`
  - vượt quá attempts → DLQ + commit offset (để không retry vô hạn)
  - commit batch theo `commit_every_n`

Requirement giải quyết:

- At-least-once + manual commit + retry + DLQ.

---

## 5) Chi tiết từng file trong `dangdatastream/producer/`

### 5.1 `data_service/dangdatastream/producer/__init__.py`

Mục đích: đánh dấu đây là python package, không có logic.

### 5.2 `data_service/dangdatastream/producer/finnhub_realtime_producer.py`

Mục đích:

- Chạy như một process “đứng giữa”: **SOURCE → BUS**
- Dùng `FinnhubRealtimeManager` subscribe symbols
- Mỗi `QuoteSnapshot` → chuyển thành `TickMessage` → publish Kafka

Các phần quan trọng:

#### `_symbols_from_env()`

- Đọc env `PRODUCER_SYMBOLS` (default `AAPL,MSFT`)
- Trả list symbol uppercase.

#### `snapshot_to_tick_message(snap: QuoteSnapshot) -> TickMessage`

- Chuyển `QuoteSnapshot` của SOURCE sang envelope chuẩn:
  - `instrument_id = snap.symbol.upper()`
  - `ts_event = snap.timestamp` (từ vendor)
  - `ts_ingest = now()` (lúc ta nhận/đóng gói)
  - `payload = {price, change, ...}`
  - `event_id = f"{symbol}:{ts_event}:{snap.source}"` (idempotency key sơ bộ)

Requirement giải quyết:

- “Thống nhất timestamp & symbology ngay tại producer”.

#### `run_realtime_producer(symbols=None, interval=10.0)`

- Tạo `KafkaTickProducer()`
- Tạo `FinnhubRealtimeManager(interval=interval)`
- Định nghĩa callback `on_quote`:
  - snapshot → TickMessage → `producer.publish(msg)`
- Subscribe các symbol
- `await mgr.start()`
- Loop sống lâu:
  - `await asyncio.sleep(5)`
  - `producer.poll_delivery_callbacks()` (drain callback)
- Khi shutdown:
  - `await mgr.stop()`
  - `producer.flush()`

Tác dụng với SOURCE:

- SOURCE “đẩy QuoteSnapshot vào callback”, producer “đẩy tiếp vào Kafka”.

Requirement giải quyết:

- Producer chạy liên tục, không flush per message, có delivery callback processing.

Chưa giải quyết:

- gap-fill/replay khi WS reconnect (để sau, thuộc SOURCE/producer logic nâng cao).

---

## 6) Chi tiết từng file trong `dangdatastream/consumer/`

### 6.1 `data_service/dangdatastream/consumer/__init__.py`

Mục đích: đánh dấu đây là python package.

### 6.2 `data_service/dangdatastream/consumer/print_ticks_consumer.py`

Mục đích:

- Consumer tối thiểu để verify “producer → kafka → consumer” chạy đúng.
- In tick ra console.
- Có dedup in-memory để minh hoạ idempotency downstream.

Các phần quan trọng:

#### `_symbols_from_env()` và `_topics_for_symbols()`

- Đọc `CONSUMER_SYMBOLS` (fallback `PRODUCER_SYMBOLS`)
- Map sang list topic bằng `topic_for_equity_tick(sym)`

#### `EventIdDeduper`

- Lưu một LRU cache của `event_id` đã thấy.
- Nếu gặp lại event_id thì bỏ qua (dedup).

> Đây chỉ là demo. Production cần dedup dựa vào storage (Redis/DB), vì restart process là mất cache.

#### `handle_tick(msg: TickMessage)`

- In ra:
  - `msg.instrument_id`
  - `msg.ts_event`
  - `payload['price']`, `payload['change']`...
  - `msg.event_id`

#### `main()`

- Tạo `KafkaTickConsumer(...)` với group id từ env
- Chạy `poll_forever(...)` với:
  - commit batch (`CONSUMER_COMMIT_EVERY_N`)
  - retry (`CONSUMER_MAX_ATTEMPTS`, `CONSUMER_RETRY_BACKOFF_SEC`)
- Dùng `EventIdDeduper` để lọc duplicate trước khi in.

Requirement giải quyết:

- Consumer at-least-once, manual commit, retry + DLQ, và có minh hoạ idempotency.

---

## 7) Mapping “requirements” → “đoạn code nào giải quyết”

### Producer (high-throughput)

- **Batching**: `KafkaTickProducer.__init_`_ (`linger.ms`, `batch.size`)
- **Compression**: `KafkaTickProducer.__init__` (`compression.type`)
- **Async produce + delivery callback**:
  - `KafkaTickProducer.publish()` (produce non-blocking)
  - `KafkaTickProducer.poll_delivery_callbacks()` được gọi định kỳ trong producer loop
- **Idempotent producer**: `enable.idempotence=True`, `acks=all`, retries lớn
- **Queue/buffer/backpressure**:
  - `queue.buffering.max.kbytes`
  - bắt `BufferError` trong `publish()` và backoff
- **Canonical timestamp/symbology**:
  - `snapshot_to_tick_message()` (uppercase symbol, ts_event, ts_ingest)

### Consumer (semantics)

- **At-least-once**: `enable.auto.commit=False` + commit sau xử lý
- **Manual commit batch**: `poll_forever(commit_every_n=...)`
- **Retry + DLQ**: `poll_forever(max_attempts=...)` + `_produce_dlq()`
- **Idempotency key**:
  - `event_id` tạo ở producer
  - dedup LRU ở consumer (demo)
- **Consumer group scaling**:
  - `group_id` trong `KafkaTickConsumer(...)`

### Message contract

- **Envelope**: `TickMessage` fields (type/version/ts_ingest/ts_event/source/instrument_id/payload/trace_id/event_id)

---

## 8) Cách chạy (tham khảo)

### Producer

```bash
export FINNHUB_API_KEY=...
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export PRODUCER_SYMBOLS=AAPL,MSFT

python -m producer.finnhub_realtime_producer
```

### Consumer

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092
export CONSUMER_SYMBOLS=AAPL,MSFT

python -m consumer.print_ticks_consumer
```

---

## 9) Những thứ cố tình chưa làm (để sau)

- **Serving layer** (Redis/Timescale/QuestDB/…)
- **Speed layer** (Flink/Bytewax bar aggregation, anomaly engine “chuẩn”)
- **Batch layer** (backfills, parquet, ETL)
- **Failover router** (multi-vendor routing)
- **Schema Registry** (Avro/Protobuf + SR)
- **Gap-fill** khi WS reconnect (replay REST để lấp khoảng trống)

