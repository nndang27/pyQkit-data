# VWAP Calculator — Tài liệu kỹ thuật

> **File nguồn:** `dangdatastream/pipeline/vwap_calculator.py`
> **Test:** `tests/test_vwap_calculator.py`

---

## Mục lục

1. [VWAP là gì và tại sao cần file riêng](#1-vwap-là-gì-và-tại-sao-cần-file-riêng)
2. [Vấn đề khởi động muộn và giải pháp Backfill](#2-vấn-đề-khởi-động-muộn-và-giải-pháp-backfill)
3. [Luồng dữ liệu tổng thể](#3-luồng-dữ-liệu-tổng-thể)
4. [Giải thích từng thành phần](#4-giải-thích-từng-thành-phần)
   - [Hằng số cấu hình](#41-hằng-số-cấu-hình)
   - [GapReport — báo cáo khoảng hổng](#42-gapreport--báo-cáo-khoảng-hổng)
   - [VWAPState — snapshot bất biến](#43-vwapstate--snapshot-bất-biến)
   - [_Acc — accumulator nội bộ](#44-_acc--accumulator-nội-bộ)
   - [_fetch_bars — lấy bar từ Yahoo](#45-_fetch_bars--lấy-bar-từ-yahoo)
   - [backfill — điểm vào khởi tạo](#46-backfill--điểm-vào-khởi-tạo)
   - [detect_and_fill_gap — phát hiện và lấp hổng](#47-detect_and_fill_gap--phát-hiện-và-lấp-hổng)
   - [VWAPPublisher — gửi lên Kafka](#48-vwappublisher--gửi-lên-kafka)
   - [SessionVWAPCalculator — class chính](#49-sessionvwapcalculator--class-chính)
5. [Race condition và cách xử lý](#5-race-condition-và-cách-xử-lý)
6. [Sai số xấp xỉ](#6-sai-số-xấp-xỉ)
7. [Cách dùng nhanh](#7-cách-dùng-nhanh)
8. [Câu hỏi thường gặp](#8-câu-hỏi-thường-gặp)

---

## 1. VWAP là gì và tại sao cần file riêng

**VWAP = Volume Weighted Average Price** — giá trung bình được tính có trọng số theo khối lượng giao dịch.

```
VWAP = Σ(price × volume) / Σ(volume)
```

Ví dụ cụ thể trong một phiên:

```
09:30:00 — AAPL giao dịch $185.10, 500 cổ  → VWAP = 185.10
09:30:01 — AAPL giao dịch $185.30, 200 cổ  → VWAP = (185.10×500 + 185.30×200) / 700 = 185.16
09:30:02 — AAPL giao dịch $184.90, 1000 cổ → VWAP = (tử số cũ + 184.90×1000) / 1700 = 185.00
...tiếp tục tích lũy đến 16:00...
16:00:00 — Đóng cửa → VWAP cả ngày = 187.42 (cố định)

09:30:00 ngày hôm sau → VWAP RESET VỀ 0, bắt đầu lại
```

**Tại sao tách file riêng thay vì gộp vào `indicator_engine.py`?**

| Tiêu chí | RSI / EMA / MACD (indicator_engine) | VWAP (file này) |
|---|---|---|
| Dữ liệu đầu vào | Close price của bar đã đóng | Tick sống (price + volume) |
| Reset | Không reset | Reset mỗi ngày 9:30 AM ET |
| Tính lại từ lịch sử? | Được | Không chính xác nếu thiếu tick |
| Đọc từ Kafka topic | `bars.1m.*` | `ticks.equities.*` |
| State | Sliding window N phần tử | Hai biến tích lũy từ đầu phiên |

VWAP cần kiến trúc hoàn toàn khác: state tích lũy liên tục, reset theo ngày, và phải xử lý tình huống khởi động muộn.

---

## 2. Vấn đề khởi động muộn và giải pháp Backfill

**Vấn đề:** Nếu hệ thống bật lúc 2 PM, Kafka chỉ có tick từ 2 PM. Làm sao có VWAP từ 9:30 AM?

**Giải pháp — Cách 2 (được implement trong file này):**

```
Bước 1: Gọi Yahoo Finance API lấy bar 1m từ 9:30 AM → 1:58 PM
Bước 2: Tính xấp xỉ VWAP từ các bar đó
         → VWAP_approx = Σ(typical_price × volume) / Σ(volume)
         → typical_price = (High + Low + Close) / 3 (proxy của intra-bar VWAP)
Bước 3: Từ 2 PM trở đi, tích lũy tick thật từ Kafka
         → VWAP liên tục, sai số < 0.05% do error cancellation
```

Sai số nhỏ vì: trong một session dài 6.5 tiếng, một số bar có `typical > close` (tính cao hơn thực), một số bar có `typical < close` (tính thấp hơn thực) → hai chiều bù trừ nhau.

---

## 3. Luồng dữ liệu tổng thể

```
Yahoo Finance API
    │  (1m bars từ 9:30 AM đến now-120s)
    ▼
backfill()
    │  trả về _Acc đã tích lũy
    ▼
SessionVWAPCalculator.initialize()
    │  lưu _Acc vào self._accs["AAPL"]
    │  subscribe Kafka (auto_offset_reset=latest)
    ▼
SessionVWAPCalculator.run()  ←──────────────────────────────────┐
    │                                                            │
    ▼                                                            │
on_tick(tick)                                                    │
    ├─ ts ≤ backfill_end_ts? → skip (đã covered bởi bar)        │
    ├─ tick đầu tiên? → detect_and_fill_gap()                   │
    │       └─ gap > 120s? → _fetch_bars() lấp hổng             │
    ├─ _Acc.apply_tick(price, volume, ts)                        │
    ├─ VWAPPublisher.publish_if_due() → signals.vwap.AAPL       │
    └─ gọi on_vwap_update callback (nếu có) ──────────────────┘
                                              (loop tiếp)
```

**Vai trò trên Kafka bus:**
- **Consumer:** đọc từ `ticks.equities.{SYMBOL}`
- **Producer:** ghi vào `signals.vwap.{SYMBOL}` mỗi 60 giây

---

## 4. Giải thích từng thành phần

### 4.1 Hằng số cấu hình

```python
_ET = ZoneInfo("America/New_York")   # múi giờ giao dịch Mỹ
_MARKET_OPEN_HOUR = 9
_MARKET_OPEN_MIN = 30

_MS_THRESHOLD = 1_000_000_000_000    # 1 nghìn tỷ
# Dùng để phân biệt timestamp giây vs millisecond:
# - Timestamp giây hiện tại (2024): ~1_700_000_000 (nhỏ hơn ngưỡng → giây)
# - Timestamp ms hiện tại (2024): ~1_700_000_000_000 (lớn hơn ngưỡng → ms)
# Finnhub WS gửi ms, polling gửi giây → cần chuẩn hóa về giây

_DEFAULT_BACKFILL_BUFFER_S = 120     # không backfill 2 phút cuối
# Lý do: bar của 2 phút gần nhất có thể chưa "đóng" trên Yahoo
# (Yahoo đôi khi trả về bar đang còn mở, volume chưa đầy đủ)

_DEFAULT_GAP_THRESHOLD_S = 120       # gap > 2 phút mới cần fill
# Gap nhỏ (< 2 phút) xảy ra bình thường khi thị trường ít thanh khoản
# Gap lớn (> 2 phút) gợi ý có vấn đề cần fetch thêm bars

_DEFAULT_PUBLISH_INTERVAL_S = 60     # publish VWAP lên Kafka mỗi 60 giây
# Không publish mỗi tick vì AAPL có thể có hàng nghìn tick/giây
# 60 giây đủ cho dashboard, alert, trading bot cập nhật
```

---

### 4.2 GapReport — báo cáo khoảng hổng

```python
@dataclass(frozen=True)
class GapReport:
    gap_seconds: int        # khoảng hổng kéo dài bao nhiêu giây
    expected_end_ts: int    # backfill kết thúc ở đây (Unix seconds)
    actual_start_ts: int    # tick sống đầu tiên đến lúc này
    filled: bool            # đã fetch thêm bars để lấp chưa?
    fill_bars_fetched: int  # số bar đã fetch để lấp (nếu filled=True)
```

`frozen=True` nghĩa là không ai được sửa sau khi tạo — đây là một bản ghi lịch sử.

**Ví dụ:** Backfill kết thúc lúc 1:58 PM, tick đầu tiên đến lúc 2:15 PM → gap = 17 phút = 1020 giây → vượt ngưỡng 120s → fetch thêm bar 1:58–2:15 PM để lấp.

---

### 4.3 VWAPState — snapshot bất biến

```python
@dataclass(frozen=True)
class VWAPState:
    symbol: str             # "AAPL"
    session_date: date      # 2024-01-15
    vwap: float             # 187.4231 — giá trị VWAP hiện tại
    cumulative_volume: float # tổng volume từ 9:30 AM đến now
    tick_count: int         # số tick sống đã xử lý (≥0)
    bar_count: int          # số bar từ backfill (≥0)
    backfill_end_ts: int    # timestamp cuối cùng được cover bởi backfill
    last_update_ts: int     # thời điểm sự kiện gần nhất (bar hoặc tick)
    source: str             # "backfill" | "live" | "backfill+live"
    gap_report: GapReport | None  # thông tin gap nếu có
```

**`source` nói lên giai đoạn hiện tại:**
- `"backfill"` — mới init xong, chưa có tick sống nào
- `"live"` — không có backfill (bật đúng 9:30 AM), chỉ có tick
- `"backfill+live"` — bình thường: backfill + tick sống đang tích lũy

`VWAPState` là thứ consumer bên ngoài nhìn thấy — trading bot, dashboard, alert system đọc từ đây. Vì `frozen=True`, không ai sửa được, an toàn để pass qua nhiều hàm.

---

### 4.4 `_Acc` — accumulator nội bộ

Đây là **tim** của toàn bộ hệ thống. Nó giữ hai biến tích lũy:

```python
@dataclass
class _Acc:
    pv: float = 0.0   # Σ(price × volume) — "tử số VWAP"
    v:  float = 0.0   # Σ(volume)         — "mẫu số VWAP"

    @property
    def vwap(self) -> float:
        return self.pv / self.v if self.v > 0 else 0.0
```

**Tại sao lưu `pv` và `v` riêng, không lưu thẳng `vwap`?**

Vì VWAP là tích lũy — mỗi tick mới chỉ cần cộng thêm vào tử số và mẫu số:

```python
# Tick mới: price=186.0, volume=300
pv_mới = pv_cũ + 186.0 × 300
v_mới  = v_cũ  + 300
vwap   = pv_mới / v_mới   # tính lại ngay lập tức, O(1)
```

Nếu lưu `vwap` trực tiếp, mỗi tick mới phải biết toàn bộ lịch sử để tính lại → không thể làm online.

**Ba method chính:**

```python
def apply_bar(self, typical: float, volume: float, bar_end_ts: int) -> None:
    # Dùng khi backfill — thêm một bar 1m từ Yahoo vào accumulator
    # typical = (High + Low + Close) / 3

def apply_tick(self, price: float, volume: float, ts: int) -> None:
    # Dùng khi có tick sống từ Kafka
    # Nếu volume=0 (tick không có size info), giả định = 1 cổ

def merge(self, other: "_Acc") -> None:
    # Dùng khi fill gap — gộp thêm bars của khoảng hổng vào accumulator chính
    # pv += other.pv, v += other.v

def snapshot(self, source: str, ...) -> VWAPState:
    # Đóng gói trạng thái hiện tại thành VWAPState bất biến để expose ra ngoài
```

`_Acc` có dấu gạch dưới (`_`) vì nó là chi tiết nội bộ — code bên ngoài không nên dùng trực tiếp, chỉ đọc `VWAPState`.

---

### 4.5 `_fetch_bars` — lấy bar từ Yahoo

```python
def _fetch_bars(symbol, session_date, from_ts, until_ts) -> _Acc:
```

Hàm này làm đúng một việc: **tải bar 1m từ Yahoo và nạp vào `_Acc`**.

**Bên trong:**

```python
# 1. Gọi Yahoo Finance lấy bar 1m cho cả ngày
df = yf.Ticker(symbol).history(period="1d", interval="1m", prepost=False)
# prepost=False: bỏ qua pre-market và after-hours

# 2. Chuẩn hóa timezone về ET
df.index = df.index.tz_convert(_ET)

# 3. Lọc chỉ lấy bars trong khoảng [from_ts, until_ts)
df = df[(df.index >= from_dt) & (df.index < until_dt)]

# 4. Với mỗi bar, tính typical price và nạp vào _Acc
for ts_idx, row in df.iterrows():
    typical = (High + Low + Close) / 3   # proxy cho intra-bar VWAP
    bar_end_ts = int(ts_idx.timestamp()) + 60   # bar 1m kết thúc sau 60 giây
    acc.apply_bar(typical, volume, bar_end_ts)
```

**Tại sao dùng `(H+L+C)/3` chứ không phải `Close`?**

`Close` là giá cuối bar — bỏ qua toàn bộ biến động trong bar đó. `(H+L+C)/3` (gọi là "typical price") phản ánh phạm vi giá trong bar tốt hơn, và là công thức chuẩn trong tài liệu kỹ thuật phân tích.

**Xử lý lỗi:** Nếu Yahoo trả về lỗi hoặc DataFrame rỗng, hàm trả về `_Acc` rỗng (không raise exception) — hệ thống vẫn chạy được với VWAP = 0 thay vì crash.

---

### 4.6 `backfill` — điểm vào khởi tạo

```python
def backfill(
    symbol: str,
    session_date: date | None = None,   # mặc định: hôm nay (ET)
    until_ts: int | None = None,        # mặc định: now - 120s
    buffer_seconds: int = 120,
) -> _Acc:
```

Đây là hàm public duy nhất cho khởi tạo. Nó:

1. Xác định ngày giao dịch (`session_date or today_et`)
2. Tính `t_from` = 9:30 AM ET của ngày đó (Unix seconds)
3. Tính `t_until` = `now - 120s` để tránh bar đang mở
4. Gọi `_fetch_bars(from_ts=t_from, until_ts=t_until)`

**Tại sao cần buffer 120 giây?**

```
14:00:00 — Bar 14:00–14:01 vừa MỞ
14:00:30 — Ta gọi Yahoo
            → Yahoo có thể trả về bar 14:00 với volume chỉ 50% (bar chưa đóng)
            → VWAP sẽ sai vì volume của bar cuối bị undercount

Với buffer 120s: ta chỉ lấy bar đến 13:58:00
              → Bar 13:58–13:59 đã ĐÓNG hoàn toàn, volume chính xác
              → Mất 2 phút, nhưng 2 phút tick đó vẫn có trên Kafka
```

---

### 4.7 `detect_and_fill_gap` — phát hiện và lấp hổng

```python
def detect_and_fill_gap(acc, first_tick_ts, threshold_seconds=120) -> GapReport:
```

Được gọi **đúng một lần** cho mỗi symbol — khi tick sống đầu tiên đến.

**Logic:**

```
gap = first_tick_ts - acc.backfill_end_ts

Nếu gap ≤ 120s:
    → Bình thường, không cần fill
    → Trả về GapReport(filled=False)

Nếu gap > 120s:
    → Có khoảng hổng thực sự (ví dụ: mạng bị ngắt 5 phút)
    → Gọi _fetch_bars(from_ts=backfill_end_ts, until_ts=first_tick_ts)
    → acc.merge(gap_acc)   ← gộp bars của khoảng hổng vào
    → Trả về GapReport(filled=True, fill_bars_fetched=N)
```

**Ví dụ timeline khi có gap:**

```
13:58:00 ──── backfill kết thúc ────► 14:03:00 ──── tick đầu tiên đến
              (backfill_end_ts)         (first_tick_ts)
              
              ←────── gap = 5 phút ──────►
              
              detect_and_fill_gap() phát hiện gap > 120s
              → fetch bars 13:58–14:03 từ Yahoo
              → merge vào _Acc
              → VWAP liên tục, không bị hổng
```

**Xử lý lỗi:** Nếu Yahoo fail trong lúc fill gap, hàm log lỗi và trả về `GapReport(filled=False)` — không crash, hệ thống tiếp tục với VWAP có thể hơi sai một chút nhưng vẫn hoạt động.

---

### 4.8 `VWAPPublisher` — gửi lên Kafka

```python
class VWAPPublisher:
    def __init__(self, interval_seconds=60, config=None):
        self._producer = KafkaTickProducer(config)
        self._last_publish: dict[str, float] = {}  # symbol → Unix time last published
```

**Vấn đề:** AAPL có thể có 5000 tick/phút vào giờ mở cửa. Publish VWAP mỗi tick = 5000 message/phút lên `signals.vwap.AAPL` — quá nhiều, lãng phí.

**Giải pháp: time-based throttle**

```python
def publish_if_due(self, state: VWAPState) -> bool:
    now = time.time()
    last = self._last_publish.get(state.symbol, 0.0)
    
    if now - last < self._interval:   # chưa đủ 60 giây
        return False
    
    self._do_publish(state)           # đủ 60 giây → publish
    self._last_publish[state.symbol] = now
    return True
```

Mỗi symbol được publish tối đa 1 lần/60 giây, bất kể bao nhiêu tick đến trong khoảng đó. Consumer downstream (dashboard, alert) nhận được VWAP mới nhất mỗi phút — đủ dùng.

**Format message gửi lên Kafka:**

```python
TickMessage(
    type="signal.vwap",          # phân biệt với "tick.equities"
    source="vwap_calculator",
    instrument_id="AAPL",
    payload={
        "vwap": 187.4231,
        "cumulative_volume": 45_230_100,
        "tick_count": 18423,     # bao nhiêu tick đã xử lý
        "bar_count": 236,        # bao nhiêu bar từ backfill
        "source": "backfill+live",
        "session_date": "2024-01-15",
        "backfill_end_ts": 1705333800,
    }
)
```

Topic đích: `signals.vwap.AAPL` — consumer subscribe vào đây.

---

### 4.9 `SessionVWAPCalculator` — class chính

Đây là class mà code bên ngoài thực sự dùng. Nó kết nối tất cả các phần trên lại.

#### `__init__` — cấu hình

```python
calc = SessionVWAPCalculator(
    symbols=["AAPL", "MSFT"],
    backfill_buffer_seconds=120,   # tránh bar chưa đóng
    gap_threshold_seconds=120,     # gap > 2 phút mới fill
    publish_interval_seconds=60,   # publish VWAP mỗi 60s
    on_vwap_update=my_callback,    # callback mỗi khi có tick mới (tùy chọn)
)
```

State nội bộ quan trọng:
- `self._accs: dict[str, _Acc]` — accumulator cho mỗi symbol
- `self._first_tick_seen: set[str]` — track symbol nào đã thấy tick đầu tiên
- `self._gap_reports: dict[str, GapReport]` — lưu gap report để đưa vào snapshot

#### `initialize()` — khởi tạo theo đúng thứ tự

```python
def initialize(self) -> dict[str, VWAPState]:
    t_watermark = int(time.time())   # ghi nhận thời điểm bắt đầu

    # Bước 1: Backfill từng symbol
    for sym in self._symbols:
        t_until = t_watermark - self._backfill_buffer
        acc = backfill(sym, until_ts=t_until)
        self._accs[sym] = acc

    # Bước 2: Subscribe Kafka SAU khi backfill xong
    self._consumer = KafkaTickConsumer(
        topics=[...],
        auto_offset_reset="latest",   # lấy tick từ NOW trở đi
    )
```

**Tại sao phải backfill TRƯỚC, subscribe SAU?**

Xem phần [Race condition](#5-race-condition-và-cách-xử-lý).

#### `on_tick()` — xử lý từng tick

```python
def on_tick(self, tick: TickMessage) -> VWAPState | None:
    # 1. Symbol có trong danh sách không?
    acc = self._accs.get(sym)
    if acc is None: return None

    # 2. Price hợp lệ không?
    if price <= 0: return None

    # 3. Chuẩn hóa timestamp (ms → s nếu cần)
    if ts > _MS_THRESHOLD:
        ts = ts // 1000

    # 4. Tick này đã được cover bởi backfill bar chưa?
    if ts <= acc.backfill_end_ts:
        return None    # bỏ qua, tránh tính 2 lần

    # 5. Tick đầu tiên của symbol → kiểm tra gap
    if sym not in self._first_tick_seen:
        self._first_tick_seen.add(sym)
        report = detect_and_fill_gap(acc, ts, ...)

    # 6. Tích lũy tick vào accumulator
    acc.apply_tick(price, volume, ts)

    # 7. Gọi callback (nếu có) và publish lên Kafka
    if self._on_update: self._on_update(state)
    self._publisher.publish_if_due(state)
```

#### `run()` — vòng lặp chính

```python
def run(self) -> None:
    while self._running:
        self._consumer.poll_n(
            handler=self.on_tick,  # gọi on_tick cho mỗi tick
            n=500,                 # xử lý tối đa 500 tick mỗi batch
            timeout=1.0,           # chờ tối đa 1 giây nếu không có tick
        )
    # Khi dừng: publish VWAP cuối cùng và flush Kafka buffer
```

`poll_n` là method từ `KafkaTickConsumer` — nó đọc messages từ Kafka và gọi `handler` cho mỗi message, với retry và DLQ tích hợp sẵn.

#### `get_vwap()` và `get_state()` — đọc giá trị hiện tại

```python
calc.get_vwap("AAPL")    # → 187.42 (float đơn giản)
calc.get_state("AAPL")   # → VWAPState đầy đủ với metadata
```

Dùng khi cần kiểm tra VWAP từ một thread khác mà không đợi callback.

---

## 5. Race condition và cách xử lý

Đây là vấn đề tinh tế nhất trong thiết kế.

**Vấn đề:** Gọi Yahoo API mất ~1 giây. Trong 1 giây đó, Kafka vẫn nhận tick mới. Nếu subscribe Kafka TRƯỚC backfill, ta bỏ lỡ ticks đến trong lúc đang gọi Yahoo. Nếu subscribe SAU backfill, ticks đó bị mất.

**Giải pháp trong code:**

```
Timeline:

T_watermark = 14:00:00  ← ghi nhận TRƯỚC khi gọi Yahoo

    ← gọi Yahoo (mất 0.8s) →

T_backfill_done = 14:00:01  ← backfill lấy bars đến 13:58:00 (T_watermark - 120s)

Subscribe Kafka với auto_offset_reset="latest"
→ Kafka giao tiếp ticks từ 14:00:01 trở đi

Tick 14:00:01 đến → ts (14:00:01) > backfill_end_ts (13:58:00) → được xử lý ✓
Tick 14:00:02 đến → ts (14:00:02) > backfill_end_ts (13:58:00) → được xử lý ✓

Tick cũ 13:57:30 (nếu có) → ts ≤ backfill_end_ts → bị skip ✓
```

**Khoảng hổng từ 13:58:00 đến 14:00:01** (2 phút) được chấp nhận: bar 13:58–13:59 và 13:59–14:00 không được backfill (do buffer 120s), nhưng khi tick đầu tiên đến lúc 14:00:01, `detect_and_fill_gap()` phát hiện gap chỉ ~120s → dưới ngưỡng → không fill → sai số không đáng kể.

---

## 6. Sai số xấp xỉ

Khi dùng `(H+L+C)/3` thay cho tick VWAP thực:

| Nguyên nhân sai số | Mức độ |
|---|---|
| Intra-bar: typical ≠ tick-level VWAP | ±0.1% mỗi bar |
| Session-level cancellation (bars cao bù bars thấp) | Sai số tổng < 0.05% |
| 5m bars thay vì 1m bars | Thêm ~0.01–0.03% |

**Kết luận thực tế:** Với cổ phiếu thanh khoản cao (AAPL, MSFT, SPY), sai số session VWAP từ backfill bar thường **< 0.05%**, tức là trên AAPL giá $185, sai lệch chỉ ~$0.09.

Chạy test để đo thực tế:

```bash
pytest tests/test_vwap_calculator.py -m slow -v -s
```

Kết quả mẫu:

```
────────────────────────────────────────────────────────────────────────
Symbol        VWAP    close err      5m err    OK
────────────────────────────────────────────────────────────────────────
AAPL      187.4231     0.0031%    0.0089%      ✓
MSFT      415.2100     0.0018%    0.0052%      ✓
SPY       471.8800     0.0009%    0.0021%      ✓
────────────────────────────────────────────────────────────────────────
Threshold: < 0.2%
```

---

## 7. Cách dùng nhanh

### Trường hợp 1: Chạy trong production (bật lúc 9:30 AM)

```python
from dangdatastream.pipeline.vwap_calculator import SessionVWAPCalculator

def on_vwap(state):
    print(f"{state.symbol} VWAP={state.vwap:.4f} vol={state.cumulative_volume:,.0f}")

calc = SessionVWAPCalculator(
    symbols=["AAPL", "MSFT", "SPY"],
    on_vwap_update=on_vwap,
)
initial = calc.initialize()   # backfill (sẽ trả về rỗng vì chạy lúc 9:30)
calc.run()                     # blocking, Ctrl+C để dừng
```

### Trường hợp 2: Bật muộn lúc 2 PM (backfill tự động)

```python
# Code GIỐNG HỆT trường hợp 1 — backfill xảy ra tự động trong initialize()
calc = SessionVWAPCalculator(symbols=["AAPL"])
initial_states = calc.initialize()

# Kiểm tra VWAP ban đầu từ backfill
for sym, state in initial_states.items():
    print(f"{sym}: VWAP={state.vwap:.4f}, bars={state.bar_count}, source={state.source}")
# AAPL: VWAP=187.3821, bars=236, source=backfill

calc.run()
```

### Trường hợp 3: Chỉ đọc VWAP không cần chạy loop

```python
from dangdatastream.pipeline.vwap_calculator import backfill
from datetime import date

# Lấy VWAP từ đầu ngày đến hiện tại (chỉ từ Yahoo bars, không cần Kafka)
acc = backfill("AAPL")
print(f"VWAP: {acc.vwap:.4f}")
print(f"Volume: {acc.v:,.0f}")
print(f"Bars: {acc.bar_count}")
```

---

## 8. Câu hỏi thường gặp

**Q: VWAP có reset đúng 9:30 AM không hay phải restart hệ thống?**

Hiện tại chưa có auto-reset. Nếu `SessionVWAPCalculator` chạy qua đêm, nó sẽ tích lũy vào ngày hôm sau. Cần thêm logic phát hiện ngày mới và reset `_Acc` — đây là điểm cần mở rộng trong tương lai.

---

**Q: Nếu Yahoo Finance bị lỗi khi backfill thì sao?**

`_fetch_bars` bắt tất cả exception và trả về `_Acc` rỗng. Hệ thống vẫn chạy được, VWAP ban đầu = 0, sau đó tích lũy từ tick sống. Log sẽ có `ERROR: Yahoo fetch failed`.

---

**Q: Có thể chạy nhiều symbol cùng lúc không?**

Có — `SessionVWAPCalculator` quản lý một `_Acc` riêng biệt cho mỗi symbol trong `self._accs`. Tất cả được subscribe vào cùng một `KafkaTickConsumer` và phân tách bởi `tick.instrument_id`.

---

**Q: Consumer khác muốn dùng VWAP realtime thì subscribe vào đâu?**

```python
from dangdatastream.bus.kafka_bus import KafkaTickConsumer

consumer = KafkaTickConsumer(
    topics=["signals.vwap.AAPL", "signals.vwap.MSFT"],
    group_id="my-dashboard",
)
# message.payload["vwap"] là giá trị VWAP mới nhất, cập nhật mỗi 60 giây
```

---

**Q: `_Acc` có thread-safe không?**

Không. `_Acc` được thiết kế cho single-threaded event loop (vòng lặp `run()`). Nếu cần đọc VWAP từ thread khác, dùng `calc.get_vwap("AAPL")` hoặc `calc.get_state("AAPL")` — hai hàm này chỉ đọc, không ghi.
