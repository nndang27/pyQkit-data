"""pipeline/bar_aggregator.py

Nhận TickMessage từ Kafka, gộp thành nến OHLCV theo các khung thời gian.

Luồng dữ liệu:
    Kafka topic: ticks.equities.AAPL
        → BarAggregatorConsumer đọc TickMessage
        → BarAggregator.process_tick() cập nhật trạng thái nến
        → Khi nến đóng: gọi on_bar callback
        → on_bar quyết định lưu đâu (Kafka bars.* / Redis / TimescaleDB)
"""

from __future__ import annotations

import time
from dataclasses import dataclass, field
from typing import Callable

from dangdatastream.bus.kafka_bus import (
    KafkaTickConsumer,
    KafkaTickProducer,
    TickMessage,
    topic_for_equity_tick,
)

# ── Các khung thời gian được hỗ trợ ──────────────────────────────────────────

SUPPORTED_INTERVALS: list[str] = ["1m", "5m", "15m", "1h", "1d"]

_INTERVAL_SECONDS: dict[str, int] = {
    "1m":  60,
    "5m":  300,
    "15m": 900,
    "1h":  3600,
    "1d":  86400,
}

# Mốc để phân biệt timestamp đơn vị millisecond (từ WS) vs second (từ poll)
_MS_THRESHOLD = 1_000_000_000_000


# ── Kiểu dữ liệu ─────────────────────────────────────────────────────────────

@dataclass(frozen=True)
class Bar:
    """Một nến OHLCV đã hoàn chỉnh (đã đóng).

    Bất biến (frozen) vì sau khi đóng không được sửa nữa.
    """
    symbol: str
    interval: str       # "1m", "5m", "15m", "1h", "1d"
    ts_open: int        # Unix seconds — thời điểm mở nến
    ts_close: int       # Unix seconds — thời điểm đóng nến (mốc mở của nến tiếp theo)
    open: float         # giá tick đầu tiên trong nến
    high: float         # giá cao nhất trong nến
    low: float          # giá thấp nhất trong nến
    close: float        # giá tick cuối cùng trong nến
    volume: float       # tổng khối lượng giao dịch trong nến
    vwap: float         # giá trung bình theo khối lượng = Σ(price×vol) / Σ(vol)
    tick_count: int     # số lượng tick đã gộp vào nến này


@dataclass
class _OpenBar:
    """Nến đang mở — có thể thay đổi, cập nhật theo từng tick mới.

    Dùng nội bộ trong BarAggregator, không expose ra ngoài.
    """
    symbol: str
    interval: str
    bucket_ts: int      # timestamp đã làm tròn xuống — là ts_open của nến này
    open: float
    high: float
    low: float
    close: float
    volume: float = 0.0
    vwap_num: float = 0.0   # tử số VWAP: Σ(price × volume)
    vwap_den: float = 0.0   # mẫu số VWAP: Σ(volume)
    tick_count: int = 0


# ── Hàm tiện ích ─────────────────────────────────────────────────────────────

def interval_to_seconds(interval: str) -> int:
    """Chuyển chuỗi khung thời gian sang số giây.

    >>> interval_to_seconds("1m")
    60
    >>> interval_to_seconds("1h")
    3600
    """
    try:
        return _INTERVAL_SECONDS[interval]
    except KeyError:
        raise ValueError(
            f"Khung thời gian '{interval}' không được hỗ trợ. "
            f"Các giá trị hợp lệ: {SUPPORTED_INTERVALS}"
        )


def floor_timestamp(ts: int, interval_seconds: int) -> int:
    """Làm tròn timestamp xuống mốc gần nhất của khung thời gian.

    Ví dụ: ts=14:23:45 (Unix), interval_seconds=300 (5m) → 14:20:00 (Unix)
    Giúp xác định tick này thuộc về nến nào.

    >>> floor_timestamp(1_000_000_145, 300)  # 14:29:05 → 14:25:00
    1000000200  # sai, thực tế: 1_000_000_145 // 300 * 300
    """
    return (ts // interval_seconds) * interval_seconds


def normalize_timestamp(ts: int | None) -> int:
    """Chuyển timestamp về đơn vị giây nếu đang ở millisecond.

    Finnhub WebSocket gửi millisecond, polling gửi second.
    """
    if ts is None:
        return int(time.time())
    if ts > _MS_THRESHOLD:
        return ts // 1000
    return ts


# ── BarAggregator ─────────────────────────────────────────────────────────────

class BarAggregator:
    """Gộp TickMessage thành nến OHLCV theo nhiều khung thời gian.

    Trạng thái các nến đang mở được giữ trong RAM.
    Mỗi lần gọi process_tick():
      - Cập nhật nến đang mở
      - Nếu tick vượt sang khung thời gian mới → đóng nến cũ, trả về

    Không thread-safe — thiết kế cho single-threaded event loop.

    Ví dụ sử dụng:
        agg = BarAggregator(intervals=["1m", "5m"])
        for tick in ticks:
            completed_bars = agg.process_tick(tick)
            for bar in completed_bars:
                save(bar)
    """

    def __init__(self, intervals: list[str] | None = None) -> None:
        self._intervals: list[str] = intervals or ["1m", "5m", "15m", "1h", "1d"]
        # Kiểm tra sớm — crash ngay nếu interval không hợp lệ
        for iv in self._intervals:
            interval_to_seconds(iv)
        # Trạng thái nến đang mở: key = (symbol, interval)
        self._open_bars: dict[tuple[str, str], _OpenBar] = {}

    @property
    def intervals(self) -> list[str]:
        return list(self._intervals)

    def process_tick(self, tick: TickMessage) -> list[Bar]:
        """Xử lý một tick. Trả về danh sách nến vừa đóng (thường rỗng hoặc 1 nến).

        Trả về rỗng khi tick vẫn nằm trong cùng khung thời gian với nến đang mở.
        Trả về 1 Bar khi tick thuộc về khung thời gian mới.
        """
        price = tick.payload.get("price")
        if not price:
            return []

        price = float(price)
        volume = float(tick.payload.get("volume") or 0.0)
        symbol = tick.instrument_id.upper()
        ts = normalize_timestamp(tick.ts_event)

        completed: list[Bar] = []

        for interval in self._intervals:
            interval_secs = interval_to_seconds(interval)
            bucket_ts = floor_timestamp(ts, interval_secs)
            key = (symbol, interval)
            open_bar = self._open_bars.get(key)

            if open_bar is None:
                # Tick đầu tiên cho symbol+interval này
                self._open_bars[key] = _new_open_bar(symbol, interval, bucket_ts, price, volume)

            elif bucket_ts > open_bar.bucket_ts:
                # Tick thuộc khung thời gian mới → đóng nến cũ
                completed.append(_close_bar(open_bar))
                self._open_bars[key] = _new_open_bar(symbol, interval, bucket_ts, price, volume)

            else:
                # Vẫn cùng khung thời gian → cập nhật nến đang mở
                _update_open_bar(open_bar, price, volume)

        return completed

    def flush_all(self) -> list[Bar]:
        """Đóng tất cả nến đang mở và trả về. Gọi khi tắt hệ thống.

        Tránh mất nến cuối cùng chưa được đóng do hết giờ giao dịch.
        """
        bars = [_close_bar(b) for b in self._open_bars.values()]
        self._open_bars.clear()
        return bars

    def open_bar_count(self) -> int:
        """Số nến đang mở. Dùng để theo dõi trạng thái."""
        return len(self._open_bars)


# ── Hàm nội bộ thao tác _OpenBar (module-level để test được) ─────────────────

def _new_open_bar(
    symbol: str, interval: str, bucket_ts: int, price: float, volume: float
) -> _OpenBar:
    """Tạo nến mới từ tick đầu tiên."""
    bar = _OpenBar(
        symbol=symbol,
        interval=interval,
        bucket_ts=bucket_ts,
        open=price,
        high=price,
        low=price,
        close=price,
    )
    _update_open_bar(bar, price, volume)
    return bar


def _update_open_bar(bar: _OpenBar, price: float, volume: float) -> None:
    """Cập nhật high/low/close/volume/vwap của nến đang mở."""
    if price > bar.high:
        bar.high = price
    if price < bar.low:
        bar.low = price
    bar.close = price
    bar.volume += volume
    bar.vwap_num += price * volume
    bar.vwap_den += volume
    bar.tick_count += 1


def _close_bar(bar: _OpenBar) -> Bar:
    """Hoàn thiện _OpenBar → Bar bất biến."""
    interval_secs = interval_to_seconds(bar.interval)
    # Nếu không có volume thì VWAP = giá đóng cửa (không thể tính khác)
    vwap = bar.vwap_num / bar.vwap_den if bar.vwap_den > 0 else bar.close
    return Bar(
        symbol=bar.symbol,
        interval=bar.interval,
        ts_open=bar.bucket_ts,
        ts_close=bar.bucket_ts + interval_secs,
        open=bar.open,
        high=bar.high,
        low=bar.low,
        close=bar.close,
        volume=bar.volume,
        vwap=round(vwap, 6),
        tick_count=bar.tick_count,
    )


# ── BarAggregatorConsumer ─────────────────────────────────────────────────────

BarCallback = Callable[[Bar], None]


class BarAggregatorConsumer:
    """Kết hợp KafkaTickConsumer + BarAggregator + phát bar ra ngoài qua callback.

    Đây là class bạn thực sự chạy trong production. Nó:
    1. Đọc tick từ Kafka
    2. Đưa vào BarAggregator để gộp
    3. Mỗi khi có nến hoàn chỉnh → gọi on_bar callback

    on_bar có thể ghi vào Kafka (bars.* topics), Redis, TimescaleDB...
    Aggregator không cần biết — separation of concerns.

    Ví dụ:
        consumer = BarAggregatorConsumer(
            symbols=["AAPL", "MSFT"],
            intervals=["1m", "5m"],
            on_bar=lambda bar: print(bar),
        )
        consumer.run()   # chạy mãi đến khi Ctrl+C
    """

    def __init__(
        self,
        symbols: list[str],
        intervals: list[str] | None = None,
        on_bar: BarCallback | None = None,
        group_id: str = "bar-aggregator",
        poll_batch: int = 500,
        poll_timeout: float = 1.0,
    ) -> None:
        self._aggregator = BarAggregator(intervals=intervals)
        self._on_bar: BarCallback = on_bar or (lambda bar: print(bar, flush=True))
        self._running = False
        self._poll_batch = poll_batch
        self._poll_timeout = poll_timeout

        topics = [topic_for_equity_tick(sym) for sym in symbols]
        self._kafka = KafkaTickConsumer(topics=topics, group_id=group_id)

    def run(self) -> None:
        """Vòng lặp chính — chạy mãi đến khi bị ngắt (KeyboardInterrupt)."""
        self._running = True
        try:
            while self._running:
                self._kafka.poll_n(
                    handler=self._handle_tick,
                    n=self._poll_batch,
                    timeout=self._poll_timeout,
                )
        except KeyboardInterrupt:
            pass
        finally:
            # Đóng tất cả nến đang dở trước khi thoát
            for bar in self._aggregator.flush_all():
                self._on_bar(bar)

    def stop(self) -> None:
        """Yêu cầu dừng vòng lặp (dùng từ thread khác)."""
        self._running = False

    def _handle_tick(self, tick: TickMessage) -> None:
        for bar in self._aggregator.process_tick(tick):
            self._on_bar(bar)


# ── Bar → Kafka publisher ─────────────────────────────────────────────────────

def topic_for_bar(bar: Bar) -> str:
    """Trả về tên Kafka topic cho một nến đã đóng.

    Quy tắc đặt tên: bars.{interval}.{SYMBOL}
        bar(AAPL, 1m)  → "bars.1m.AAPL"
        bar(MSFT, 5m)  → "bars.5m.MSFT"
        bar(SPY,  1h)  → "bars.1h.SPY"

    Consumer downstream (storage, indicator engine...) subscribe vào
    các topic này thay vì gọi lại aggregator.
    """
    return f"bars.{bar.interval}.{bar.symbol.upper()}"


def bar_to_tick_message(bar: Bar) -> TickMessage:
    """Chuyển Bar đã đóng thành TickMessage để gửi vào Kafka.

    Dùng lại cùng phong bì TickMessage thay vì tạo format riêng —
    giúp consumer downstream dùng chung KafkaTickConsumer để đọc.

    Các trường đặc trưng của bar:
        type       = "bar.1m" / "bar.5m" / ...  (phân biệt với "tick.equities")
        ts_event   = ts_close  (thời điểm nến đóng — thời điểm bar "xảy ra")
        ts_ingest  = thời điểm aggregator tạo ra bar này
        event_id   = "{symbol}:{interval}:{ts_open}" — duy nhất, dùng để dedup
        payload    = toàn bộ OHLCV + vwap + tick_count + ts_open
    """
    return TickMessage(
        type=f"bar.{bar.interval}",
        version=1,
        ts_ingest=int(time.time()),
        ts_event=bar.ts_close,
        source="bar_aggregator",
        instrument_id=bar.symbol,
        payload={
            "ts_open":     bar.ts_open,
            "ts_close":    bar.ts_close,
            "open":        bar.open,
            "high":        bar.high,
            "low":         bar.low,
            "close":       bar.close,
            "volume":      bar.volume,
            "vwap":        bar.vwap,
            "tick_count":  bar.tick_count,
        },
        event_id=f"{bar.symbol}:{bar.interval}:{bar.ts_open}",
    )


class BarKafkaPublisher:
    """Nhận Bar đã đóng và đẩy vào Kafka topic bars.{interval}.{symbol}.

    Dùng làm on_bar callback cho BarAggregatorConsumer:

        publisher = BarKafkaPublisher()
        consumer = BarAggregatorConsumer(
            symbols=["AAPL", "MSFT"],
            on_bar=publisher.publish,   # ← truyền vào đây
        )
        consumer.run()

    Luồng dữ liệu sau khi thêm publisher:
        ticks.equities.AAPL  (Kafka)
            → BarAggregatorConsumer đọc tick
            → BarAggregator gộp thành Bar
            → BarKafkaPublisher.publish(bar)
            → bars.1m.AAPL   (Kafka)  ← consumer khác (storage, indicator...) đọc từ đây
    """

    def __init__(self) -> None:
        self._producer = KafkaTickProducer()

    def publish(self, bar: Bar) -> None:
        """Chuyển bar thành TickMessage và gửi vào đúng topic bars.*."""
        msg = bar_to_tick_message(bar)
        topic = topic_for_bar(bar)
        self._producer.publish_to(topic, msg)

    def flush(self) -> None:
        """Đảm bảo tất cả bar đã được gửi đi trước khi thoát."""
        self._producer.flush()
