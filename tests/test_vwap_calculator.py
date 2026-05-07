"""tests/test_vwap_calculator.py

Tests cho pipeline/vwap_calculator.py.

Cấu trúc:
  - TestAccMath          : unit tests thuần toán học, không cần I/O
  - TestBackfillLogic    : unit tests logic backfill (mock Yahoo)
  - TestGapDetection     : unit tests gap detection + fill (mock _fetch_bars)
  - TestSkipOldTicks     : unit tests skip tick đã covered bởi bars
  - TestApproximationError: đo sai số thực tế (cần internet, đánh dấu slow)

Chạy nhanh (không cần internet):
    pytest tests/test_vwap_calculator.py -m "not slow" -v

Chạy đầy đủ kể cả đo sai số:
    pytest tests/test_vwap_calculator.py -v -s
"""

from __future__ import annotations

import time
from datetime import date, datetime, timezone
from unittest.mock import MagicMock, patch
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from dangdatastream.bus.kafka_bus import TickMessage
from dangdatastream.pipeline.vwap_calculator import (
    GapReport,
    SessionVWAPCalculator,
    VWAPState,
    _Acc,
    _fetch_bars,
    backfill,
    detect_and_fill_gap,
)

_ET = ZoneInfo("America/New_York")


# ── Helpers ───────────────────────────────────────────────────────────────────

def make_tick(
    symbol: str,
    price: float,
    ts: int,
    volume: float = 100.0,
) -> TickMessage:
    return TickMessage(
        type="tick.equities",
        version=1,
        ts_ingest=ts,
        ts_event=ts,
        source="test",
        instrument_id=symbol,
        payload={"price": price, "volume": volume},
        event_id=f"{symbol}:{ts}",
    )


def _last_trading_day() -> date:
    """Trả về ngày giao dịch gần nhất (bỏ qua cuối tuần)."""
    today = datetime.now(_ET).date()
    import datetime as dt
    d = today
    for _ in range(7):
        if d.weekday() < 5:
            return d
        d -= dt.timedelta(days=1)
    return today


# ── TestAccMath ───────────────────────────────────────────────────────────────

class TestAccMath:
    """Kiểm tra tính toán VWAP thuần toán học."""

    def test_empty_acc_returns_zero_vwap(self):
        acc = _Acc("AAPL", date.today())
        assert acc.vwap == 0.0
        assert acc.v == 0.0

    def test_single_tick_vwap_equals_price(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_tick(185.0, 500, ts=1000)
        assert acc.vwap == pytest.approx(185.0)
        assert acc.tick_count == 1

    def test_two_equal_volume_ticks(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_tick(100.0, 1000, ts=1000)
        acc.apply_tick(110.0, 1000, ts=1001)
        # Equal volume → VWAP = mean = 105
        assert acc.vwap == pytest.approx(105.0)

    def test_volume_weighted(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_tick(100.0, 100, ts=1000)
        acc.apply_tick(110.0, 900, ts=1001)
        # VWAP = (100×100 + 110×900) / 1000 = 109.0
        assert acc.vwap == pytest.approx(109.0)

    def test_zero_volume_tick_treated_as_one_share(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_tick(185.0, 0, ts=1000)
        assert acc.vwap == pytest.approx(185.0)
        assert acc.v == pytest.approx(1.0)

    def test_negative_price_ignored(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_tick(-5.0, 100, ts=1000)
        assert acc.tick_count == 0
        assert acc.v == 0.0

    def test_single_bar(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(185.0, 10_000, bar_end_ts=1060)
        assert acc.vwap == pytest.approx(185.0)
        assert acc.bar_count == 1
        assert acc.backfill_end_ts == 1060

    def test_two_bars_equal_volume(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(100.0, 1000, bar_end_ts=1060)
        acc.apply_bar(110.0, 1000, bar_end_ts=1120)
        assert acc.vwap == pytest.approx(105.0)
        assert acc.bar_count == 2

    def test_bar_zero_volume_skipped(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(185.0, 0, bar_end_ts=1060)
        assert acc.bar_count == 0
        assert acc.v == 0.0

    def test_bar_zero_price_skipped(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(0.0, 1000, bar_end_ts=1060)
        assert acc.bar_count == 0

    def test_backfill_end_ts_tracks_maximum(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(100.0, 1000, bar_end_ts=2000)
        acc.apply_bar(110.0, 1000, bar_end_ts=1500)   # older
        assert acc.backfill_end_ts == 2000

    def test_merge_two_accumulators(self):
        acc1 = _Acc("AAPL", date.today())
        acc1.apply_tick(100.0, 1000, ts=1000)

        acc2 = _Acc("AAPL", date.today())
        acc2.apply_bar(110.0, 1000, bar_end_ts=2000)

        acc1.merge(acc2)
        # VWAP = (100×1000 + 110×1000) / 2000 = 105
        assert acc1.vwap == pytest.approx(105.0)
        assert acc1.bar_count == 1
        assert acc1.tick_count == 1
        assert acc1.backfill_end_ts == 2000

    def test_merge_backfill_end_ts_is_max(self):
        acc1 = _Acc("AAPL", date.today())
        acc1.apply_bar(100.0, 1000, bar_end_ts=5000)

        acc2 = _Acc("AAPL", date.today())
        acc2.apply_bar(100.0, 1000, bar_end_ts=3000)  # earlier

        acc1.merge(acc2)
        assert acc1.backfill_end_ts == 5000  # max preserved

    def test_snapshot_source_label(self):
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(185.0, 1000, bar_end_ts=1000)
        state = acc.snapshot("backfill+live")
        assert state.source == "backfill+live"
        assert state.vwap == pytest.approx(185.0)
        assert state.bar_count == 1

    def test_bars_and_ticks_combined(self):
        """Bar backfill + live ticks chính xác toán học."""
        acc = _Acc("AAPL", date.today())
        # Backfill: 3 bars, total volume = 3000
        acc.apply_bar(100.0, 1000, bar_end_ts=1060)
        acc.apply_bar(102.0, 1000, bar_end_ts=1120)
        acc.apply_bar(104.0, 1000, bar_end_ts=1180)
        # Live: 2 ticks
        acc.apply_tick(106.0, 500, ts=1200)
        acc.apply_tick(108.0, 500, ts=1201)
        # VWAP = (100×1000 + 102×1000 + 104×1000 + 106×500 + 108×500) / 4000
        #      = (100000 + 102000 + 104000 + 53000 + 54000) / 4000
        #      = 413000 / 4000 = 103.25
        assert acc.vwap == pytest.approx(103.25)


# ── TestBackfillLogic ─────────────────────────────────────────────────────────

class TestBackfillLogic:
    """Kiểm tra backfill() với Yahoo API được mock."""

    def _make_yahoo_df(self, prices: list[float], volumes: list[int], start_ts: int) -> pd.DataFrame:
        """Tạo DataFrame giả giống format Yahoo Finance 1m bars."""
        idx = pd.date_range(
            start=datetime.fromtimestamp(start_ts, tz=_ET),
            periods=len(prices),
            freq="1min",
        )
        return pd.DataFrame({
            "Open": prices,
            "High": [p + 0.5 for p in prices],
            "Low": [p - 0.5 for p in prices],
            "Close": prices,
            "Volume": volumes,
        }, index=idx)

    def test_backfill_applies_bars_correctly(self):
        market_open = datetime(2024, 1, 15, 9, 30, 0, tzinfo=_ET)
        start_ts = int(market_open.timestamp())
        df = self._make_yahoo_df([100.0, 101.0, 102.0], [1000, 1000, 1000], start_ts)

        with patch("dangdatastream.pipeline.vwap_calculator.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.history.return_value = df
            acc = backfill(
                "AAPL",
                session_date=date(2024, 1, 15),
                until_ts=start_ts + 3 * 60 + 1,
            )

        assert acc.bar_count == 3
        # typical = (100.5 + 99.5 + 100.0) / 3 = 100.0, etc.
        # VWAP should be near 101.0 (average of 100, 101, 102)
        assert acc.vwap == pytest.approx(101.0, rel=0.01)

    def test_backfill_empty_yahoo_returns_empty_acc(self):
        with patch("dangdatastream.pipeline.vwap_calculator.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.history.return_value = pd.DataFrame()
            acc = backfill("AAPL", session_date=date(2024, 1, 15), until_ts=int(time.time()))

        assert acc.bar_count == 0
        assert acc.vwap == 0.0

    def test_backfill_filters_by_time_range(self):
        """Bars after until_ts không được áp dụng."""
        market_open = datetime(2024, 1, 15, 9, 30, 0, tzinfo=_ET)
        start_ts = int(market_open.timestamp())
        # 10 bars
        df = self._make_yahoo_df(
            [100.0] * 10, [1000] * 10, start_ts
        )

        cutoff = start_ts + 5 * 60  # chỉ lấy 5 bars đầu

        with patch("dangdatastream.pipeline.vwap_calculator.yf.Ticker") as mock_ticker:
            mock_ticker.return_value.history.return_value = df
            acc = backfill("AAPL", session_date=date(2024, 1, 15), until_ts=cutoff)

        assert acc.bar_count == 5

    def test_backfill_until_before_market_open_returns_empty(self):
        market_open = datetime(2024, 1, 15, 9, 30, 0, tzinfo=_ET)
        too_early = int(market_open.timestamp()) - 60  # 1 phút trước mở cửa

        with patch("dangdatastream.pipeline.vwap_calculator.yf.Ticker"):
            acc = backfill("AAPL", session_date=date(2024, 1, 15), until_ts=too_early)

        assert acc.bar_count == 0


# ── TestGapDetection ──────────────────────────────────────────────────────────

class TestGapDetection:
    """Kiểm tra detect_and_fill_gap()."""

    def _acc_with_backfill_end(self, symbol: str, backfill_end_ts: int) -> _Acc:
        acc = _Acc(symbol, date.today())
        acc.apply_bar(100.0, 1000, bar_end_ts=backfill_end_ts)
        return acc

    def test_small_gap_not_filled(self):
        acc = self._acc_with_backfill_end("AAPL", backfill_end_ts=10_000)
        report = detect_and_fill_gap(acc, first_tick_ts=10_060, threshold_seconds=120)

        assert report.gap_seconds == 60
        assert report.filled is False
        assert report.fill_bars_fetched == 0
        assert acc.bar_count == 1   # unchanged

    def test_large_gap_triggers_fill(self):
        acc = self._acc_with_backfill_end("AAPL", backfill_end_ts=10_000)

        gap_acc = _Acc("AAPL", date.today())
        gap_acc.apply_bar(105.0, 500, bar_end_ts=10_600)

        with patch(
            "dangdatastream.pipeline.vwap_calculator._fetch_bars",
            return_value=gap_acc,
        ) as mock_fetch:
            report = detect_and_fill_gap(acc, first_tick_ts=10_700, threshold_seconds=120)
            mock_fetch.assert_called_once_with(
                "AAPL", acc.session_date,
                from_ts=10_000,
                until_ts=10_700,
            )

        assert report.gap_seconds == 700
        assert report.filled is True
        assert report.fill_bars_fetched == 1
        assert acc.bar_count == 2           # merged
        assert acc.backfill_end_ts == 10_600  # updated

    def test_negative_gap_treated_as_zero(self):
        """Tick đến sớm hơn backfill_end — gap = 0."""
        acc = self._acc_with_backfill_end("AAPL", backfill_end_ts=10_000)
        report = detect_and_fill_gap(acc, first_tick_ts=9_500, threshold_seconds=120)
        assert report.gap_seconds == 0
        assert report.filled is False

    def test_gap_fill_fetch_failure_returns_unfilled(self):
        acc = self._acc_with_backfill_end("AAPL", backfill_end_ts=10_000)

        with patch(
            "dangdatastream.pipeline.vwap_calculator._fetch_bars",
            side_effect=RuntimeError("Network error"),
        ):
            report = detect_and_fill_gap(acc, first_tick_ts=15_000, threshold_seconds=120)

        assert report.filled is False
        assert acc.bar_count == 1  # unchanged after error

    def test_gap_fill_with_zero_bars_marks_filled_true(self):
        """Yahoo không có bars trong khoảng gap — vẫn đánh dấu filled=True."""
        acc = self._acc_with_backfill_end("AAPL", backfill_end_ts=10_000)

        empty_acc = _Acc("AAPL", date.today())  # 0 bars

        with patch(
            "dangdatastream.pipeline.vwap_calculator._fetch_bars",
            return_value=empty_acc,
        ):
            report = detect_and_fill_gap(acc, first_tick_ts=15_000, threshold_seconds=120)

        assert report.filled is True
        assert report.fill_bars_fetched == 0


# ── TestSkipOldTicks ──────────────────────────────────────────────────────────

class TestSkipOldTicks:
    """Kiểm tra logic skip tick đã covered bởi backfill bars."""

    def _make_calculator_with_backfill(self, backfill_end_ts: int) -> SessionVWAPCalculator:
        calc = SessionVWAPCalculator(symbols=["AAPL"])
        acc = _Acc("AAPL", date.today())
        acc.apply_bar(100.0, 1000, bar_end_ts=backfill_end_ts)
        calc._accs["AAPL"] = acc
        return calc

    def test_tick_before_backfill_end_skipped(self):
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)
        tick = make_tick("AAPL", 105.0, ts=9_000)  # before backfill_end

        result = calc.on_tick(tick)
        assert result is None
        assert calc._accs["AAPL"].tick_count == 0

    def test_tick_equal_to_backfill_end_skipped(self):
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)
        tick = make_tick("AAPL", 105.0, ts=10_000)  # exactly at boundary

        result = calc.on_tick(tick)
        assert result is None

    def test_tick_after_backfill_end_processed(self):
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)

        with patch(
            "dangdatastream.pipeline.vwap_calculator.detect_and_fill_gap",
            return_value=GapReport(0, 10_000, 10_001, False, 0),
        ):
            tick = make_tick("AAPL", 105.0, ts=10_001, volume=500)
            result = calc.on_tick(tick)

        assert result is not None
        assert calc._accs["AAPL"].tick_count == 1
        assert result.tick_count == 1

    def test_millisecond_ts_normalized(self):
        """Tick với timestamp millisecond thực tế phải được chuyển sang giây."""
        # Dùng timestamp thực để vượt ngưỡng _MS_THRESHOLD = 1_000_000_000_000
        ts_s = 1_700_000_100   # Unix seconds (tháng 11/2023)
        calc = self._make_calculator_with_backfill(backfill_end_ts=ts_s - 10)
        tick_ms = make_tick("AAPL", 105.0, ts=ts_s * 1000, volume=500)  # ms format

        with patch(
            "dangdatastream.pipeline.vwap_calculator.detect_and_fill_gap",
            return_value=GapReport(0, ts_s - 10, ts_s, False, 0),
        ):
            result = calc.on_tick(tick_ms)

        assert result is not None
        assert calc._accs["AAPL"].last_ts == ts_s  # stored as seconds, not ms

    def test_unknown_symbol_returns_none(self):
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)
        tick = make_tick("MSFT", 400.0, ts=10_001)
        result = calc.on_tick(tick)
        assert result is None

    def test_gap_detected_only_on_first_tick(self):
        """detect_and_fill_gap phải chỉ được gọi một lần cho mỗi symbol."""
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)

        with patch(
            "dangdatastream.pipeline.vwap_calculator.detect_and_fill_gap",
            return_value=GapReport(0, 10_000, 10_001, False, 0),
        ) as mock_detect:
            for ts in [10_001, 10_002, 10_003]:
                calc.on_tick(make_tick("AAPL", 105.0, ts=ts, volume=100))

        mock_detect.assert_called_once()  # chỉ gọi 1 lần dù có 3 ticks

    def test_source_label_backfill_only_before_first_tick(self):
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)
        state = calc.get_state("AAPL")
        assert state is not None
        assert state.source == "backfill"

    def test_source_label_backfill_plus_live_after_tick(self):
        calc = self._make_calculator_with_backfill(backfill_end_ts=10_000)
        with patch(
            "dangdatastream.pipeline.vwap_calculator.detect_and_fill_gap",
            return_value=GapReport(0, 10_000, 10_001, False, 0),
        ):
            calc.on_tick(make_tick("AAPL", 105.0, ts=10_001, volume=100))

        state = calc.get_state("AAPL")
        assert state is not None
        assert state.source == "backfill+live"


# ── TestApproximationError ────────────────────────────────────────────────────

@pytest.mark.slow
class TestApproximationError:
    """
    Đo sai số xấp xỉ khi dùng bar (H+L+C)/3 thay vì tick thực.

    Ground truth : session VWAP từ 1m bars dùng close×volume  (finest available từ Yahoo)
    Xấp xỉ 1    : session VWAP từ 1m bars dùng typical_price×volume  (cách backfill dùng)
    Xấp xỉ 2    : session VWAP từ 5m bars dùng typical_price×volume  (coarser granularity)

    Lý thuyết: sai số session < 0.1% do error cancellation across bars.
    Tại mỗi bar, typical có thể cao hoặc thấp hơn close → bù trừ nhau theo session.

    Yêu cầu: internet. Chạy: pytest -m slow -v -s
    """

    SYMBOLS = ["AAPL", "MSFT", "SPY"]
    MAX_ERROR = 0.002  # 0.2% — conservative bound, thực tế thường <0.05%

    @staticmethod
    def _get_1m_bars(symbol: str) -> pd.DataFrame | None:
        try:
            df = yf.Ticker(symbol).history(period="1d", interval="1m", prepost=False)
        except Exception:
            return None

        if df.empty or len(df) < 10:
            return None

        if df.index.tzinfo is None:
            df.index = df.index.tz_localize("UTC")
        df.index = df.index.tz_convert(_ET)

        # Lọc giờ giao dịch: 9:30 – 16:00 ET
        day = df.index[0]
        open_dt = day.replace(hour=9, minute=30, second=0, microsecond=0)
        close_dt = day.replace(hour=16, minute=0, second=0, microsecond=0)
        df = df[(df.index >= open_dt) & (df.index < close_dt)].copy()
        return df if not df.empty else None

    @staticmethod
    def _session_vwap_close(df: pd.DataFrame) -> float:
        """Ground truth: close×volume per bar."""
        pv = (df["Close"] * df["Volume"]).sum()
        v = df["Volume"].sum()
        return float(pv / v) if v > 0 else 0.0

    @staticmethod
    def _session_vwap_typical(df: pd.DataFrame) -> float:
        """Xấp xỉ: (H+L+C)/3 × volume per bar — đây là cách backfill dùng."""
        typical = (df["High"] + df["Low"] + df["Close"]) / 3
        pv = (typical * df["Volume"]).sum()
        v = df["Volume"].sum()
        return float(pv / v) if v > 0 else 0.0

    @staticmethod
    def _resample_5m(df: pd.DataFrame) -> pd.DataFrame:
        return df.resample("5min").agg({
            "High": "max",
            "Low": "min",
            "Close": "last",
            "Volume": "sum",
        }).dropna()

    @staticmethod
    def _relative_error(approx: float, truth: float) -> float:
        return abs(approx - truth) / truth if truth > 0 else float("inf")

    @pytest.mark.parametrize("symbol", SYMBOLS)
    def test_typical_vs_close_error_1m(self, symbol: str):
        """
        Sai số khi dùng (H+L+C)/3 thay close trên 1m bars.
        Đây là sai số cơ bản của phương pháp backfill từ Yahoo.
        """
        import yfinance as yf  # noqa: PLC0415

        df = self._get_1m_bars(symbol)
        if df is None:
            pytest.skip(f"Không lấy được data cho {symbol} (thị trường đóng hoặc lỗi mạng)")

        truth = self._session_vwap_close(df)
        approx = self._session_vwap_typical(df)
        err = self._relative_error(approx, truth)

        print(
            f"\n{symbol} [1m typical vs close]: "
            f"truth={truth:.4f} | approx={approx:.4f} | error={err:.4%}"
        )
        assert err < self.MAX_ERROR, (
            f"{symbol}: sai số {err:.4%} vượt ngưỡng {self.MAX_ERROR:.1%}"
        )

    @pytest.mark.parametrize("symbol", SYMBOLS)
    def test_5m_bars_vs_1m_ground_truth(self, symbol: str):
        """
        Sai số khi backfill dùng 5m bars thay vì 1m bars.
        Mô phỏng trường hợp Yahoo chỉ có data 5m cho ngày cũ.
        """
        import yfinance as yf  # noqa: PLC0415

        df_1m = self._get_1m_bars(symbol)
        if df_1m is None:
            pytest.skip(f"Không lấy được data cho {symbol}")

        df_5m = self._resample_5m(df_1m)
        if df_5m.empty:
            pytest.skip(f"Không resample được 5m bars cho {symbol}")

        truth = self._session_vwap_typical(df_1m)   # 1m là reference
        approx = self._session_vwap_typical(df_5m)  # 5m là xấp xỉ
        err = self._relative_error(approx, truth)

        print(
            f"\n{symbol} [5m vs 1m]: "
            f"1m_bars={len(df_1m)} | 5m_bars={len(df_5m)} | "
            f"truth={truth:.4f} | approx={approx:.4f} | error={err:.4%}"
        )
        assert err < self.MAX_ERROR, (
            f"{symbol}: sai số 5m vs 1m là {err:.4%} vượt ngưỡng {self.MAX_ERROR:.1%}"
        )

    @pytest.mark.parametrize("symbol", SYMBOLS)
    def test_partial_day_error(self, symbol: str):
        """
        Mô phỏng late start lúc 11:30 AM:
        VWAP từ 9:30–11:30 dùng 5m bars (xấp xỉ) vs 1m bars (truth).
        """
        import yfinance as yf  # noqa: PLC0415

        df_1m = self._get_1m_bars(symbol)
        if df_1m is None:
            pytest.skip(f"Không lấy được data cho {symbol}")

        # Chỉ lấy 2 giờ đầu
        cutoff = df_1m.index[0].replace(hour=11, minute=30, second=0, microsecond=0)
        df_1m_partial = df_1m[df_1m.index < cutoff]
        if len(df_1m_partial) < 5:
            pytest.skip(f"Không đủ data partial-day cho {symbol}")

        df_5m_partial = self._resample_5m(df_1m_partial)

        truth = self._session_vwap_typical(df_1m_partial)
        approx = self._session_vwap_typical(df_5m_partial)
        err = self._relative_error(approx, truth)

        print(
            f"\n{symbol} [partial 9:30–11:30]: "
            f"1m_bars={len(df_1m_partial)} | 5m_bars={len(df_5m_partial)} | "
            f"truth={truth:.4f} | approx={approx:.4f} | error={err:.4%}"
        )
        assert err < self.MAX_ERROR

    def test_error_summary_table(self, capsys):
        """
        In bảng tổng hợp sai số cho tất cả symbols.
        Dùng để quan sát nhanh khi chạy với -s.
        """
        import yfinance as yf  # noqa: PLC0415

        rows = []
        for sym in self.SYMBOLS:
            df_1m = self._get_1m_bars(sym)
            if df_1m is None:
                rows.append((sym, 0.0, 0.0, 0.0, 0.0, "N/A"))
                continue

            df_5m = self._resample_5m(df_1m)
            truth = self._session_vwap_typical(df_1m)
            approx_typical = self._session_vwap_close(df_1m)
            approx_5m = self._session_vwap_typical(df_5m) if not df_5m.empty else 0.0

            err_typical = self._relative_error(approx_typical, truth)
            err_5m = self._relative_error(approx_5m, truth)
            status = "✓" if max(err_typical, err_5m) < self.MAX_ERROR else "✗"
            rows.append((sym, truth, approx_typical, err_typical, err_5m, status))

        print("\n")
        print("─" * 72)
        print(f"{'Symbol':<8} {'VWAP':>10} {'close err':>12} {'5m err':>12} {'OK':>4}")
        print("─" * 72)
        for sym, truth, _, err_t, err_5, status in rows:
            print(
                f"{sym:<8} {truth:>10.4f} {err_t:>11.4%} {err_5:>11.4%} {status:>4}"
            )
        print("─" * 72)
        print(f"Threshold: < {self.MAX_ERROR:.1%}\n")

        failing = [r for r in rows if r[5] == "✗"]
        assert not failing, f"Symbols vượt ngưỡng sai số: {[r[0] for r in failing]}"
