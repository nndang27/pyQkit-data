"""Unit tests cho pipeline/bar_aggregator.py.

Không cần Kafka chạy — test BarAggregator trực tiếp với TickMessage giả.
"""

from __future__ import annotations

import time
import pytest

from dangdatastream.bus.kafka_bus import TickMessage
from dangdatastream.pipeline.bar_aggregator import (
    Bar,
    BarAggregator,
    _close_bar,
    bar_to_tick_message,
    topic_for_bar,
    _new_open_bar,
    _update_open_bar,
    floor_timestamp,
    interval_to_seconds,
    normalize_timestamp,
)


# ── Helper ────────────────────────────────────────────────────────────────────

def make_tick(
    symbol: str,
    price: float,
    ts: int,                # Unix seconds
    volume: float = 0.0,
    source: str = "test",
) -> TickMessage:
    """Tạo TickMessage giả để dùng trong test."""
    return TickMessage(
        type="tick.equities",
        version=1,
        ts_ingest=ts,
        ts_event=ts,
        source=source,
        instrument_id=symbol,
        payload={"price": price, "volume": volume},
    )


# Mốc thời gian cố định để test dễ tính toán
# 2024-01-15 10:00:00 UTC = 1705312800
BASE_TS = 1_705_312_800   # đúng mốc phút, 5 phút, giờ


# ── Hàm tiện ích ─────────────────────────────────────────────────────────────

class TestIntervalToSeconds:
    def test_1m(self):
        assert interval_to_seconds("1m") == 60

    def test_5m(self):
        assert interval_to_seconds("5m") == 300

    def test_15m(self):
        assert interval_to_seconds("15m") == 900

    def test_1h(self):
        assert interval_to_seconds("1h") == 3600

    def test_1d(self):
        assert interval_to_seconds("1d") == 86400

    def test_unknown_raises(self):
        with pytest.raises(ValueError, match="không được hỗ trợ"):
            interval_to_seconds("2m")

    def test_empty_raises(self):
        with pytest.raises(ValueError):
            interval_to_seconds("")


class TestFloorTimestamp:
    def test_already_on_boundary(self):
        # BASE_TS là đúng mốc 1 phút
        assert floor_timestamp(BASE_TS, 60) == BASE_TS

    def test_rounds_down_1m(self):
        ts = BASE_TS + 45          # 10:00:45
        assert floor_timestamp(ts, 60) == BASE_TS  # → 10:00:00

    def test_rounds_down_5m(self):
        ts = BASE_TS + 3 * 60 + 20  # 10:03:20
        expected = BASE_TS           # → 10:00:00
        assert floor_timestamp(ts, 300) == expected

    def test_next_bucket_5m(self):
        ts = BASE_TS + 5 * 60      # 10:05:00 — mốc tiếp theo
        assert floor_timestamp(ts, 300) == BASE_TS + 300

    def test_1h_boundary(self):
        ts = BASE_TS + 30 * 60     # 10:30:00
        assert floor_timestamp(ts, 3600) == BASE_TS  # → 10:00:00


class TestNormalizeTimestamp:
    def test_seconds_unchanged(self):
        ts = 1_705_312_800
        assert normalize_timestamp(ts) == ts

    def test_milliseconds_converted(self):
        ts_ms = 1_705_312_800_000
        assert normalize_timestamp(ts_ms) == 1_705_312_800

    def test_none_returns_current_time(self):
        before = int(time.time())
        result = normalize_timestamp(None)
        after = int(time.time())
        assert before <= result <= after


# ── _OpenBar helpers ──────────────────────────────────────────────────────────

class TestOpenBarHelpers:
    def test_new_open_bar_sets_ohlc(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=10.0)
        assert bar.open == 100.0
        assert bar.high == 100.0
        assert bar.low == 100.0
        assert bar.close == 100.0

    def test_new_open_bar_tick_count_is_1(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=10.0)
        assert bar.tick_count == 1

    def test_update_raises_high(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        _update_open_bar(bar, price=105.0, volume=0.0)
        assert bar.high == 105.0
        assert bar.close == 105.0  # close = giá mới nhất

    def test_update_lowers_low(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        _update_open_bar(bar, price=95.0, volume=0.0)
        assert bar.low == 95.0

    def test_update_does_not_change_open(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        _update_open_bar(bar, price=110.0, volume=0.0)
        assert bar.open == 100.0   # open không bao giờ thay đổi

    def test_update_increments_tick_count(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        _update_open_bar(bar, price=101.0, volume=0.0)
        _update_open_bar(bar, price=102.0, volume=0.0)
        assert bar.tick_count == 3  # 1 từ _new_open_bar + 2 lần update

    def test_close_bar_sets_ts_close(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        closed = _close_bar(bar)
        assert closed.ts_open == BASE_TS
        assert closed.ts_close == BASE_TS + 60   # 1 phút sau

    def test_close_bar_is_frozen(self):
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        closed = _close_bar(bar)
        with pytest.raises((AttributeError, TypeError)):
            closed.close = 999.0   # type: ignore  — Bar là frozen dataclass


# ── VWAP ─────────────────────────────────────────────────────────────────────

class TestVwap:
    def test_vwap_single_tick_no_volume(self):
        # Không có volume → VWAP = close
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=0.0)
        closed = _close_bar(bar)
        assert closed.vwap == 100.0

    def test_vwap_equal_volumes(self):
        # 2 tick cùng volume → VWAP = trung bình giá
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=10.0)
        _update_open_bar(bar, price=110.0, volume=10.0)
        closed = _close_bar(bar)
        assert closed.vwap == pytest.approx(105.0)

    def test_vwap_weighted_correctly(self):
        # tick1: price=100, vol=10  → đóng góp 1000
        # tick2: price=110, vol=20  → đóng góp 2200
        # VWAP = (1000+2200) / (10+20) = 3200/30 ≈ 106.667
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=10.0)
        _update_open_bar(bar, price=110.0, volume=20.0)
        closed = _close_bar(bar)
        assert closed.vwap == pytest.approx(106.666_667, rel=1e-5)

    def test_vwap_higher_volume_pulls_toward_that_price(self):
        # Volume lớn hơn ở giá 200 → VWAP phải gần 200 hơn 100
        bar = _new_open_bar("AAPL", "1m", BASE_TS, price=100.0, volume=1.0)
        _update_open_bar(bar, price=200.0, volume=99.0)
        closed = _close_bar(bar)
        assert closed.vwap > 150.0   # phải lệch về phía 200


# ── BarAggregator ─────────────────────────────────────────────────────────────

class TestBarAggregator:

    # ── Khởi tạo ─────────────────────────────────────────────────────────────

    def test_default_intervals(self):
        agg = BarAggregator()
        assert agg.intervals == ["1m", "5m", "15m", "1h", "1d"]

    def test_custom_intervals(self):
        agg = BarAggregator(intervals=["1m", "1h"])
        assert agg.intervals == ["1m", "1h"]

    def test_invalid_interval_raises_on_init(self):
        with pytest.raises(ValueError):
            BarAggregator(intervals=["2m"])

    def test_starts_with_no_open_bars(self):
        agg = BarAggregator(intervals=["1m"])
        assert agg.open_bar_count() == 0

    # ── Tick đầu tiên ────────────────────────────────────────────────────────

    def test_first_tick_returns_no_bar(self):
        agg = BarAggregator(intervals=["1m"])
        tick = make_tick("AAPL", price=100.0, ts=BASE_TS)
        bars = agg.process_tick(tick)
        assert bars == []

    def test_first_tick_opens_one_bar_per_interval(self):
        agg = BarAggregator(intervals=["1m", "5m"])
        tick = make_tick("AAPL", price=100.0, ts=BASE_TS)
        agg.process_tick(tick)
        assert agg.open_bar_count() == 2   # 1 bar cho 1m, 1 bar cho 5m

    # ── Nhiều tick cùng nến ──────────────────────────────────────────────────

    def test_multiple_ticks_same_bucket_no_bar_closed(self):
        agg = BarAggregator(intervals=["1m"])
        for i in range(10):
            tick = make_tick("AAPL", price=100.0 + i, ts=BASE_TS + i)
            bars = agg.process_tick(tick)
            assert bars == []

    def test_ohlcv_accumulated_correctly(self):
        agg = BarAggregator(intervals=["1m"])

        # 3 tick trong cùng 1 phút
        tick1 = make_tick("AAPL", price=100.0, ts=BASE_TS + 0,  volume=10.0)
        tick2 = make_tick("AAPL", price=105.0, ts=BASE_TS + 20, volume=5.0)
        tick3 = make_tick("AAPL", price=98.0,  ts=BASE_TS + 40, volume=15.0)

        agg.process_tick(tick1)
        agg.process_tick(tick2)
        agg.process_tick(tick3)

        # Tick vượt sang phút tiếp theo → đóng nến
        tick4 = make_tick("AAPL", price=102.0, ts=BASE_TS + 60)
        bars = agg.process_tick(tick4)

        assert len(bars) == 1
        bar = bars[0]
        assert bar.open == 100.0   # giá tick đầu tiên
        assert bar.high == 105.0   # giá cao nhất
        assert bar.low == 98.0     # giá thấp nhất
        assert bar.close == 98.0   # giá tick cuối cùng
        assert bar.volume == pytest.approx(30.0)  # 10+5+15
        assert bar.tick_count == 3

    # ── Nến đóng khi vượt mốc thời gian ─────────────────────────────────────

    def test_bar_closes_when_new_bucket(self):
        agg = BarAggregator(intervals=["1m"])
        tick1 = make_tick("AAPL", price=100.0, ts=BASE_TS)
        tick2 = make_tick("AAPL", price=101.0, ts=BASE_TS + 60)  # phút mới
        agg.process_tick(tick1)
        bars = agg.process_tick(tick2)
        assert len(bars) == 1

    def test_closed_bar_timestamps(self):
        agg = BarAggregator(intervals=["1m"])
        tick1 = make_tick("AAPL", price=100.0, ts=BASE_TS)
        tick2 = make_tick("AAPL", price=101.0, ts=BASE_TS + 60)
        agg.process_tick(tick1)
        bars = agg.process_tick(tick2)

        bar = bars[0]
        assert bar.ts_open == BASE_TS
        assert bar.ts_close == BASE_TS + 60

    def test_closed_bar_symbol_and_interval(self):
        agg = BarAggregator(intervals=["5m"])
        tick1 = make_tick("MSFT", price=300.0, ts=BASE_TS)
        tick2 = make_tick("MSFT", price=301.0, ts=BASE_TS + 300)  # 5 phút mới
        agg.process_tick(tick1)
        bars = agg.process_tick(tick2)

        assert bars[0].symbol == "MSFT"
        assert bars[0].interval == "5m"

    # ── Nhiều interval ────────────────────────────────────────────────────────

    def test_one_tick_updates_all_intervals(self):
        agg = BarAggregator(intervals=["1m", "5m", "1h"])
        tick = make_tick("AAPL", price=100.0, ts=BASE_TS)
        agg.process_tick(tick)
        # 3 interval × 1 symbol = 3 nến đang mở
        assert agg.open_bar_count() == 3

    def test_1m_closes_but_5m_stays_open(self):
        agg = BarAggregator(intervals=["1m", "5m"])
        tick1 = make_tick("AAPL", price=100.0, ts=BASE_TS)
        tick2 = make_tick("AAPL", price=101.0, ts=BASE_TS + 60)   # qua 1 phút, chưa qua 5 phút
        agg.process_tick(tick1)
        bars = agg.process_tick(tick2)

        # Chỉ 1m đóng, 5m chưa đóng
        closed_intervals = {b.interval for b in bars}
        assert "1m" in closed_intervals
        assert "5m" not in closed_intervals

    def test_5m_closes_correctly(self):
        agg = BarAggregator(intervals=["5m"])
        tick1 = make_tick("AAPL", price=100.0, ts=BASE_TS)
        tick2 = make_tick("AAPL", price=101.0, ts=BASE_TS + 300)  # qua đúng 5 phút
        agg.process_tick(tick1)
        bars = agg.process_tick(tick2)
        assert len(bars) == 1
        assert bars[0].interval == "5m"

    # ── Nhiều symbol ─────────────────────────────────────────────────────────

    def test_two_symbols_tracked_independently(self):
        agg = BarAggregator(intervals=["1m"])
        tick_aapl = make_tick("AAPL", price=150.0, ts=BASE_TS)
        tick_msft = make_tick("MSFT", price=300.0, ts=BASE_TS)
        agg.process_tick(tick_aapl)
        agg.process_tick(tick_msft)
        assert agg.open_bar_count() == 2

    def test_symbols_do_not_mix_ohlcv(self):
        agg = BarAggregator(intervals=["1m"])
        agg.process_tick(make_tick("AAPL", price=100.0, ts=BASE_TS))
        agg.process_tick(make_tick("MSFT", price=300.0, ts=BASE_TS))

        # Đóng AAPL
        bars = agg.process_tick(make_tick("AAPL", price=101.0, ts=BASE_TS + 60))
        aapl_bar = next(b for b in bars if b.symbol == "AAPL")
        assert aapl_bar.open == 100.0   # không bị ảnh hưởng bởi MSFT

    def test_closing_one_symbol_does_not_close_other(self):
        agg = BarAggregator(intervals=["1m"])
        agg.process_tick(make_tick("AAPL", price=100.0, ts=BASE_TS))
        agg.process_tick(make_tick("MSFT", price=300.0, ts=BASE_TS))

        # Chỉ AAPL vượt sang phút mới
        bars = agg.process_tick(make_tick("AAPL", price=101.0, ts=BASE_TS + 60))
        symbols = {b.symbol for b in bars}
        assert symbols == {"AAPL"}   # MSFT chưa đóng

    # ── Tick không hợp lệ ────────────────────────────────────────────────────

    def test_tick_with_no_price_ignored(self):
        agg = BarAggregator(intervals=["1m"])
        bad_tick = TickMessage(
            type="tick.equities",
            version=1,
            ts_ingest=BASE_TS,
            ts_event=BASE_TS,
            source="test",
            instrument_id="AAPL",
            payload={},          # không có price
        )
        bars = agg.process_tick(bad_tick)
        assert bars == []
        assert agg.open_bar_count() == 0   # không tạo nến

    def test_tick_with_zero_price_ignored(self):
        agg = BarAggregator(intervals=["1m"])
        tick = make_tick("AAPL", price=0.0, ts=BASE_TS)
        bars = agg.process_tick(tick)
        assert bars == []

    # ── Millisecond timestamp từ WebSocket ───────────────────────────────────

    def test_millisecond_timestamp_normalized(self):
        agg = BarAggregator(intervals=["1m"])
        # Finnhub WS gửi millisecond
        ts_ms = BASE_TS * 1000
        ts_ms_next_min = (BASE_TS + 60) * 1000

        tick1 = make_tick("AAPL", price=100.0, ts=ts_ms)
        tick2 = make_tick("AAPL", price=101.0, ts=ts_ms_next_min)
        agg.process_tick(tick1)
        bars = agg.process_tick(tick2)

        # Phải nhận ra đây là 2 phút khác nhau dù timestamp là ms
        assert len(bars) == 1
        assert bars[0].ts_open == BASE_TS          # đã chuyển về seconds

    # ── flush_all ─────────────────────────────────────────────────────────────

    def test_flush_all_returns_open_bars(self):
        agg = BarAggregator(intervals=["1m", "5m"])
        agg.process_tick(make_tick("AAPL", price=100.0, ts=BASE_TS))
        bars = agg.flush_all()
        assert len(bars) == 2   # 1m và 5m của AAPL

    def test_flush_all_clears_state(self):
        agg = BarAggregator(intervals=["1m"])
        agg.process_tick(make_tick("AAPL", price=100.0, ts=BASE_TS))
        agg.flush_all()
        assert agg.open_bar_count() == 0

    def test_flush_all_on_empty_aggregator(self):
        agg = BarAggregator(intervals=["1m"])
        bars = agg.flush_all()
        assert bars == []

    def test_flush_all_bar_has_correct_ohlcv(self):
        agg = BarAggregator(intervals=["1m"])
        agg.process_tick(make_tick("AAPL", price=100.0, ts=BASE_TS,      volume=10.0))
        agg.process_tick(make_tick("AAPL", price=110.0, ts=BASE_TS + 30, volume=20.0))
        bars = agg.flush_all()

        bar = bars[0]
        assert bar.open == 100.0
        assert bar.high == 110.0
        assert bar.close == 110.0
        assert bar.volume == pytest.approx(30.0)

    # ── Symbol được chuẩn hóa chữ hoa ────────────────────────────────────────

    def test_symbol_normalized_to_uppercase(self):
        agg = BarAggregator(intervals=["1m"])
        tick = make_tick("aapl", price=100.0, ts=BASE_TS)    # chữ thường
        agg.process_tick(tick)
        bars = agg.flush_all()
        assert bars[0].symbol == "AAPL"

    # ── Nhiều nến liên tiếp ───────────────────────────────────────────────────

    def test_multiple_bars_over_time(self):
        """3 phút liên tiếp → 2 nến đóng, 1 nến đang mở."""
        agg = BarAggregator(intervals=["1m"])

        agg.process_tick(make_tick("AAPL", price=100.0, ts=BASE_TS))       # phút 1
        bars1 = agg.process_tick(make_tick("AAPL", price=101.0, ts=BASE_TS + 60))  # phút 2
        bars2 = agg.process_tick(make_tick("AAPL", price=102.0, ts=BASE_TS + 120)) # phút 3

        assert len(bars1) == 1
        assert bars1[0].close == 100.0   # nến phút 1 đóng tại 100

        assert len(bars2) == 1
        assert bars2[0].close == 101.0   # nến phút 2 đóng tại 101

        # Phút 3 vẫn đang mở
        assert agg.open_bar_count() == 1


# ── topic_for_bar ─────────────────────────────────────────────────────────────

class TestTopicForBar:
    def _make_bar(self, symbol: str, interval: str) -> Bar:
        return Bar(
            symbol=symbol, interval=interval,
            ts_open=BASE_TS, ts_close=BASE_TS + 60,
            open=100.0, high=100.0, low=100.0, close=100.0,
            volume=0.0, vwap=100.0, tick_count=1,
        )

    def test_1m_topic(self):
        bar = self._make_bar("AAPL", "1m")
        assert topic_for_bar(bar) == "bars.1m.AAPL"

    def test_5m_topic(self):
        bar = self._make_bar("MSFT", "5m")
        assert topic_for_bar(bar) == "bars.5m.MSFT"

    def test_1h_topic(self):
        bar = self._make_bar("SPY", "1h")
        assert topic_for_bar(bar) == "bars.1h.SPY"

    def test_symbol_always_uppercase(self):
        bar = self._make_bar("aapl", "1m")
        assert topic_for_bar(bar) == "bars.1m.AAPL"


# ── bar_to_tick_message ───────────────────────────────────────────────────────

class TestBarToTickMessage:
    def _make_bar(self) -> Bar:
        return Bar(
            symbol="AAPL", interval="1m",
            ts_open=BASE_TS, ts_close=BASE_TS + 60,
            open=100.0, high=105.0, low=98.0, close=103.0,
            volume=1500.0, vwap=101.5, tick_count=42,
        )

    def test_type_contains_interval(self):
        msg = bar_to_tick_message(self._make_bar())
        assert msg.type == "bar.1m"

    def test_instrument_id_is_symbol(self):
        msg = bar_to_tick_message(self._make_bar())
        assert msg.instrument_id == "AAPL"

    def test_ts_event_is_ts_close(self):
        # ts_event = ts_close: thời điểm nến xảy ra = khi nó đóng
        msg = bar_to_tick_message(self._make_bar())
        assert msg.ts_event == BASE_TS + 60

    def test_source_is_bar_aggregator(self):
        msg = bar_to_tick_message(self._make_bar())
        assert msg.source == "bar_aggregator"

    def test_event_id_unique_per_bar(self):
        # event_id = "AAPL:1m:{ts_open}" — đủ để dedup
        msg = bar_to_tick_message(self._make_bar())
        assert msg.event_id == f"AAPL:1m:{BASE_TS}"

    def test_payload_contains_ohlcv(self):
        bar = self._make_bar()
        msg = bar_to_tick_message(bar)
        p = msg.payload
        assert p["open"]  == bar.open
        assert p["high"]  == bar.high
        assert p["low"]   == bar.low
        assert p["close"] == bar.close
        assert p["volume"] == bar.volume

    def test_payload_contains_vwap_and_tick_count(self):
        bar = self._make_bar()
        msg = bar_to_tick_message(bar)
        assert msg.payload["vwap"]       == bar.vwap
        assert msg.payload["tick_count"] == bar.tick_count

    def test_payload_contains_ts_open_and_ts_close(self):
        bar = self._make_bar()
        msg = bar_to_tick_message(bar)
        assert msg.payload["ts_open"]  == BASE_TS
        assert msg.payload["ts_close"] == BASE_TS + 60

    def test_to_bytes_is_valid_json(self):
        import json
        msg = bar_to_tick_message(self._make_bar())
        raw = msg.to_bytes()
        parsed = json.loads(raw)
        assert parsed["type"] == "bar.1m"
        assert parsed["instrument_id"] == "AAPL"

    def test_different_intervals_produce_different_types(self):
        bar_1m = Bar("AAPL", "1m",  BASE_TS, BASE_TS+60,   100.0, 100.0, 100.0, 100.0, 0.0, 100.0, 1)
        bar_5m = Bar("AAPL", "5m",  BASE_TS, BASE_TS+300,  100.0, 100.0, 100.0, 100.0, 0.0, 100.0, 1)
        assert bar_to_tick_message(bar_1m).type == "bar.1m"
        assert bar_to_tick_message(bar_5m).type == "bar.5m"
