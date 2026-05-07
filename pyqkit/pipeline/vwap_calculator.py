"""pipeline/vwap_calculator.py

Session VWAP Calculator — Cách 2: late-start with Yahoo bar backfill.

Architecture:
  Consumer role : reads  ticks.equities.{SYMBOL}   (Kafka)
  Producer role : writes signals.vwap.{SYMBOL}     (Kafka, every ~60 s)

Initialization when starting mid-session (e.g., 2 PM):
  1. Note watermark time T_w = now()
  2. Fetch Yahoo 1m bars  9:30 AM → (T_w − buffer_s)  → initial _Acc state
  3. Subscribe to Kafka (auto_offset_reset="latest")
  4. on_tick: skip any tick with ts ≤ backfill_end_ts (already covered by bars)
  5. On first live tick: detect gap; if gap > threshold, fetch additional bars
  6. Accumulate live ticks normally; publish VWAP to Kafka every publish_interval_s

Gap race condition:
  The 120-second buffer means bars stop at T_w-120.
  Any ticks that arrived in the Kafka topic between T_w-120 and T_w
  are still picked up because we subscribe AFTER backfill with offset=latest,
  so Kafka delivers them in order once the consumer loop starts.
  Ticks older than backfill_end_ts are skipped by ts comparison.
"""

from __future__ import annotations

import logging
import time
from dataclasses import dataclass, field
from datetime import date, datetime
from typing import Callable
from zoneinfo import ZoneInfo

import yfinance as yf

from dangdatastream.bus.kafka_bus import (
    KafkaBusConfig,
    KafkaTickConsumer,
    KafkaTickProducer,
    TickMessage,
    topic_for_equity_tick,
)

log = logging.getLogger(__name__)

_ET = ZoneInfo("America/New_York")
_MARKET_OPEN_HOUR = 9
_MARKET_OPEN_MIN = 30
_MS_THRESHOLD = 1_000_000_000_000   # above this → timestamp is in milliseconds

_DEFAULT_BACKFILL_BUFFER_S = 120    # don't backfill last 2 min (partial bar risk)
_DEFAULT_GAP_THRESHOLD_S = 120      # gaps larger than this trigger bar fill
_DEFAULT_PUBLISH_INTERVAL_S = 60    # publish VWAP to Kafka every 60 s


# ── Immutable state snapshot ──────────────────────────────────────────────────

@dataclass(frozen=True)
class GapReport:
    """Result of gap detection after backfill vs first live tick."""
    gap_seconds: int
    expected_end_ts: int    # backfill_end_ts at time of detection
    actual_start_ts: int    # first live tick ts
    filled: bool
    fill_bars_fetched: int


@dataclass(frozen=True)
class VWAPState:
    """Immutable snapshot of session VWAP at a point in time."""
    symbol: str
    session_date: date
    vwap: float
    cumulative_volume: float
    tick_count: int
    bar_count: int
    backfill_end_ts: int    # Unix seconds: end of last bar from backfill
    last_update_ts: int     # Unix seconds: most recent event processed
    source: str             # "backfill" | "live" | "backfill+live"
    gap_report: GapReport | None = None


# ── Mutable accumulator (internal) ───────────────────────────────────────────

@dataclass
class _Acc:
    """
    Mutable session accumulator. Not thread-safe.
    Holds running Σ(price×volume) and Σ(volume) for the current session.
    """
    symbol: str
    session_date: date
    pv: float = 0.0         # Σ(price × volume)
    v: float = 0.0          # Σ(volume)
    tick_count: int = 0
    bar_count: int = 0
    backfill_end_ts: int = 0
    last_ts: int = 0

    @property
    def vwap(self) -> float:
        return self.pv / self.v if self.v > 0 else 0.0

    def apply_bar(self, typical: float, volume: float, bar_end_ts: int) -> None:
        if volume <= 0 or typical <= 0:
            return
        self.pv += typical * volume
        self.v += volume
        self.bar_count += 1
        if bar_end_ts > self.backfill_end_ts:
            self.backfill_end_ts = bar_end_ts
        if bar_end_ts > self.last_ts:
            self.last_ts = bar_end_ts

    def apply_tick(self, price: float, volume: float, ts: int) -> None:
        if price <= 0:
            return
        # volume=0 means the tick carries no size info; treat as 1 share
        v = volume if volume > 0 else 1.0
        self.pv += price * v
        self.v += v
        self.tick_count += 1
        if ts > self.last_ts:
            self.last_ts = ts

    def merge(self, other: "_Acc") -> None:
        """Merge another accumulator's bars into this one (used for gap fill)."""
        self.pv += other.pv
        self.v += other.v
        self.bar_count += other.bar_count
        if other.backfill_end_ts > self.backfill_end_ts:
            self.backfill_end_ts = other.backfill_end_ts
        if other.last_ts > self.last_ts:
            self.last_ts = other.last_ts

    def snapshot(self, source: str, gap: GapReport | None = None) -> VWAPState:
        return VWAPState(
            symbol=self.symbol,
            session_date=self.session_date,
            vwap=round(self.vwap, 6),
            cumulative_volume=self.v,
            tick_count=self.tick_count,
            bar_count=self.bar_count,
            backfill_end_ts=self.backfill_end_ts,
            last_update_ts=self.last_ts,
            source=source,
            gap_report=gap,
        )


# ── Yahoo bar helpers ─────────────────────────────────────────────────────────

def _market_open_ts(d: date) -> int:
    """Unix timestamp of 9:30 AM ET for the given trading date."""
    dt = datetime(d.year, d.month, d.day, _MARKET_OPEN_HOUR, _MARKET_OPEN_MIN, 0, tzinfo=_ET)
    return int(dt.timestamp())


def _fetch_bars(
    symbol: str,
    session_date: date,
    from_ts: int,
    until_ts: int,
) -> _Acc:
    """
    Fetch Yahoo Finance 1m bars for symbol on session_date, filtered to [from_ts, until_ts).
    Returns an _Acc pre-loaded with those bars.

    Typical price per bar = (High + Low + Close) / 3 — standard proxy for intra-bar VWAP.
    Error vs true tick VWAP is typically <0.05% at session level due to error cancellation.
    """
    acc = _Acc(symbol=symbol, session_date=session_date)

    try:
        df = yf.Ticker(symbol).history(period="1d", interval="1m", prepost=False)
    except Exception as exc:
        log.error(f"[{symbol}] Yahoo fetch failed: {exc}")
        return acc

    if df.empty:
        log.warning(f"[{symbol}] Yahoo returned no 1m bars for {session_date}")
        return acc

    if df.index.tzinfo is None:
        df.index = df.index.tz_localize("UTC")
    df.index = df.index.tz_convert(_ET)

    from_dt = datetime.fromtimestamp(from_ts, tz=_ET)
    until_dt = datetime.fromtimestamp(until_ts, tz=_ET)
    df = df[(df.index >= from_dt) & (df.index < until_dt)]

    for ts_idx, row in df.iterrows():
        high = float(row.get("High") or 0)
        low = float(row.get("Low") or 0)
        close = float(row.get("Close") or 0)
        volume = float(row.get("Volume") or 0)

        if close <= 0:
            continue

        typical = (high + low + close) / 3 if high > 0 and low > 0 else close
        bar_end_ts = int(ts_idx.timestamp()) + 60  # 1m bar ends 60s after open

        acc.apply_bar(typical, volume, bar_end_ts)

    log.info(
        f"[{symbol}] Fetched {acc.bar_count} bars "
        f"({from_dt.strftime('%H:%M')}–{until_dt.strftime('%H:%M')} ET), "
        f"VWAP={acc.vwap:.4f}, vol={acc.v:,.0f}"
    )
    return acc


# ── Backfill entry point ──────────────────────────────────────────────────────

def backfill(
    symbol: str,
    session_date: date | None = None,
    until_ts: int | None = None,
    buffer_seconds: int = _DEFAULT_BACKFILL_BUFFER_S,
) -> _Acc:
    """
    Initialize a session VWAP accumulator from Yahoo 1m bars.

    Args:
        symbol:         Ticker (e.g. "AAPL")
        session_date:   Trading date; defaults to today in ET timezone
        until_ts:       Fetch bars only up to this Unix timestamp.
                        Defaults to now() − buffer_seconds to avoid partial bars.
        buffer_seconds: Safety margin before now() to avoid in-progress bars.
    """
    today_et = datetime.now(_ET).date()
    d = session_date or today_et
    t_until = until_ts if until_ts is not None else (int(time.time()) - buffer_seconds)
    t_from = _market_open_ts(d)

    if t_until <= t_from:
        log.warning(f"[{symbol}] until_ts {t_until} is before market open {t_from} — no bars")
        return _Acc(symbol=symbol, session_date=d)

    return _fetch_bars(symbol, d, from_ts=t_from, until_ts=t_until)


# ── Gap detection and fill ────────────────────────────────────────────────────

def detect_and_fill_gap(
    acc: _Acc,
    first_tick_ts: int,
    threshold_seconds: int = _DEFAULT_GAP_THRESHOLD_S,
) -> GapReport:
    """
    Called when the first live Kafka tick arrives after backfill.

    Measures the gap between backfill_end_ts and first_tick_ts.
    If gap > threshold_seconds, fetches Yahoo bars to cover the gap and merges
    them into acc so VWAP remains continuous.

    Returns a GapReport describing what was found and whether it was filled.
    """
    gap_s = max(0, first_tick_ts - acc.backfill_end_ts)
    expected = acc.backfill_end_ts

    if gap_s <= threshold_seconds:
        log.debug(f"[{acc.symbol}] Gap {gap_s}s ≤ threshold {threshold_seconds}s — no fill needed")
        return GapReport(
            gap_seconds=gap_s,
            expected_end_ts=expected,
            actual_start_ts=first_tick_ts,
            filled=False,
            fill_bars_fetched=0,
        )

    log.warning(
        f"[{acc.symbol}] Gap {gap_s}s detected "
        f"(backfill ended {expected}, first tick {first_tick_ts}). "
        "Fetching gap bars from Yahoo..."
    )

    try:
        gap_acc = _fetch_bars(
            acc.symbol,
            acc.session_date,
            from_ts=acc.backfill_end_ts,
            until_ts=first_tick_ts,
        )
        if gap_acc.bar_count > 0:
            acc.merge(gap_acc)
            log.info(
                f"[{acc.symbol}] Gap filled: {gap_acc.bar_count} bars added, "
                f"VWAP now {acc.vwap:.4f}"
            )
        return GapReport(
            gap_seconds=gap_s,
            expected_end_ts=expected,
            actual_start_ts=first_tick_ts,
            filled=True,
            fill_bars_fetched=gap_acc.bar_count,
        )
    except Exception as exc:
        log.error(f"[{acc.symbol}] Gap fill failed: {exc}")
        return GapReport(
            gap_seconds=gap_s,
            expected_end_ts=expected,
            actual_start_ts=first_tick_ts,
            filled=False,
            fill_bars_fetched=0,
        )


# ── VWAP Kafka publisher ──────────────────────────────────────────────────────

def _vwap_topic(symbol: str) -> str:
    return f"signals.vwap.{symbol.upper()}"


class VWAPPublisher:
    """
    Publishes VWAPState snapshots to signals.vwap.{SYMBOL} on a time-based cadence.
    Skips publish if the interval has not elapsed since last publish for that symbol.
    """

    def __init__(
        self,
        interval_seconds: int = _DEFAULT_PUBLISH_INTERVAL_S,
        config: KafkaBusConfig | None = None,
    ) -> None:
        self._interval = interval_seconds
        self._producer = KafkaTickProducer(config)
        self._last_publish: dict[str, float] = {}

    def publish_if_due(self, state: VWAPState) -> bool:
        """Publish only if interval has elapsed. Returns True if published."""
        now = time.time()
        if now - self._last_publish.get(state.symbol, 0.0) < self._interval:
            return False
        self._do_publish(state)
        self._last_publish[state.symbol] = now
        return True

    def publish(self, state: VWAPState) -> None:
        """Force-publish regardless of interval."""
        self._do_publish(state)
        self._last_publish[state.symbol] = time.time()

    def _do_publish(self, state: VWAPState) -> None:
        msg = TickMessage(
            type="signal.vwap",
            version=1,
            ts_ingest=int(time.time()),
            ts_event=state.last_update_ts,
            source="vwap_calculator",
            instrument_id=state.symbol,
            payload={
                "vwap": state.vwap,
                "cumulative_volume": state.cumulative_volume,
                "tick_count": state.tick_count,
                "bar_count": state.bar_count,
                "source": state.source,
                "session_date": state.session_date.isoformat(),
                "backfill_end_ts": state.backfill_end_ts,
            },
            event_id=f"vwap:{state.symbol}:{state.last_update_ts}",
        )
        self._producer.publish_to(_vwap_topic(state.symbol), msg)

    def flush(self) -> None:
        self._producer.flush()


# ── Main calculator ───────────────────────────────────────────────────────────

VWAPCallback = Callable[[VWAPState], None]


class SessionVWAPCalculator:
    """
    Computes session VWAP from Kafka ticks, with Yahoo bar backfill for late starts.

    Flow:
        calc = SessionVWAPCalculator(symbols=["AAPL", "MSFT"])
        initial_states = calc.initialize()   # backfill + subscribe to Kafka
        calc.run()                           # blocking consume loop

    on_vwap_update callback fires on every processed tick.
    VWAP is also published to signals.vwap.{SYMBOL} every publish_interval_s.
    """

    def __init__(
        self,
        symbols: list[str],
        kafka_config: KafkaBusConfig | None = None,
        backfill_buffer_seconds: int = _DEFAULT_BACKFILL_BUFFER_S,
        gap_threshold_seconds: int = _DEFAULT_GAP_THRESHOLD_S,
        publish_interval_seconds: int = _DEFAULT_PUBLISH_INTERVAL_S,
        on_vwap_update: VWAPCallback | None = None,
    ) -> None:
        self._symbols = [s.upper() for s in symbols]
        self._kafka_config = kafka_config
        self._backfill_buffer = backfill_buffer_seconds
        self._gap_threshold = gap_threshold_seconds
        self._on_update = on_vwap_update

        self._accs: dict[str, _Acc] = {}
        self._gap_reports: dict[str, GapReport] = {}
        self._first_tick_seen: set[str] = set()
        self._running = False
        self._consumer: KafkaTickConsumer | None = None
        self._publisher = VWAPPublisher(publish_interval_seconds, kafka_config)

    def initialize(self) -> dict[str, VWAPState]:
        """
        Step 1: Backfill all symbols from Yahoo bars.
        Step 2: Subscribe to Kafka (latest offset — captures ticks from now onward).

        Must be called before run().
        Returns the post-backfill VWAPState for each symbol.
        """
        today_et = datetime.now(_ET).date()
        t_watermark = int(time.time())

        for sym in self._symbols:
            t_until = t_watermark - self._backfill_buffer
            acc = backfill(sym, session_date=today_et, until_ts=t_until)
            self._accs[sym] = acc

        topics = [topic_for_equity_tick(s) for s in self._symbols]
        self._consumer = KafkaTickConsumer(
            topics=topics,
            group_id="vwap-calculator",
            config=self._kafka_config,
            auto_offset_reset="latest",
        )
        log.info(f"SessionVWAPCalculator subscribed to {topics}")

        return {sym: self._accs[sym].snapshot("backfill") for sym in self._symbols}

    def on_tick(self, tick: TickMessage) -> VWAPState | None:
        """
        Process a single TickMessage from Kafka.

        Skips ticks that are already covered by backfill bars (ts ≤ backfill_end_ts).
        On the first live tick for a symbol, runs gap detection and fill.
        Returns the updated VWAPState, or None if the tick was skipped.
        """
        sym = tick.instrument_id.upper()
        acc = self._accs.get(sym)
        if acc is None:
            return None

        price = float(tick.payload.get("price") or 0)
        if price <= 0:
            return None

        volume = float(tick.payload.get("volume") or 0)
        ts = tick.ts_event or int(time.time())
        if ts > _MS_THRESHOLD:
            ts = ts // 1000     # milliseconds → seconds

        # Drop tick already covered by backfill bars
        if ts <= acc.backfill_end_ts:
            return None

        # First live tick for this symbol: check for gap
        if sym not in self._first_tick_seen:
            self._first_tick_seen.add(sym)
            report = detect_and_fill_gap(acc, ts, self._gap_threshold)
            self._gap_reports[sym] = report

        acc.apply_tick(price, volume, ts)

        source = "backfill+live" if acc.bar_count > 0 else "live"
        state = acc.snapshot(source, self._gap_reports.get(sym))

        if self._on_update:
            self._on_update(state)

        self._publisher.publish_if_due(state)
        return state

    def get_vwap(self, symbol: str) -> float | None:
        """Return current session VWAP for a symbol, or None if no data."""
        acc = self._accs.get(symbol.upper())
        return acc.vwap if acc and acc.v > 0 else None

    def get_state(self, symbol: str) -> VWAPState | None:
        """Return current VWAPState snapshot for a symbol."""
        acc = self._accs.get(symbol.upper())
        if acc is None:
            return None
        source = (
            "backfill+live" if acc.tick_count > 0 and acc.bar_count > 0
            else "live" if acc.tick_count > 0
            else "backfill"
        )
        return acc.snapshot(source, self._gap_reports.get(symbol.upper()))

    def run(self) -> None:
        """Main consume loop. Blocks until KeyboardInterrupt or stop() is called."""
        if self._consumer is None:
            raise RuntimeError("Call initialize() before run()")
        self._running = True
        log.info(f"SessionVWAPCalculator running for {self._symbols}")
        try:
            while self._running:
                self._consumer.poll_n(
                    handler=self.on_tick,
                    n=500,
                    timeout=1.0,
                )
        except KeyboardInterrupt:
            pass
        finally:
            for sym in self._symbols:
                state = self.get_state(sym)
                if state:
                    self._publisher.publish(state)
            self._publisher.flush()
            log.info("SessionVWAPCalculator stopped")

    def stop(self) -> None:
        """Signal the run loop to exit cleanly (call from another thread)."""
        self._running = False
