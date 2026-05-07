# ARCHITECTURE.md — Kiến trúc toàn diện của dangdatastream

> Tài liệu này phân tích trạng thái hiện tại, chỉ ra những điểm còn thiếu,
> và vạch ra kiến trúc mục tiêu để xây dựng một hệ thống dữ liệu tài chính
> chất lượng cao phục vụ cả **quant trading** lẫn **các mô hình AI agentic**.

---

## MỤC LỤC

1. [Hệ thống hiện tại đã có gì](#1-hệ-thống-hiện-tại-đã-có-gì)
2. [Mục tiêu cần đạt](#2-mục-tiêu-cần-đạt)
3. [Kiến trúc mục tiêu](#3-kiến-trúc-mục-tiêu)
4. [Phân tích từng lớp — đang thiếu gì](#4-phân-tích-từng-lớp--đang-thiếu-gì)
5. [Cấu trúc thư mục đề xuất](#5-cấu-trúc-thư-mục-đề-xuất)
6. [Danh sách API và hàm cần xây dựng](#6-danh-sách-api-và-hàm-cần-xây-dựng)
7. [Lộ trình triển khai theo thứ tự ưu tiên](#7-lộ-trình-triển-khai-theo-thứ-tự-ưu-tiên)

---

## 1. Hệ thống hiện tại đã có gì

### Giải thích nhanh để dễ hình dung

Hãy nghĩ hệ thống data service như một **nhà máy chế biến thực phẩm**:
- **Nguồn cung cấp nguyên liệu** = các nhà cung cấp dữ liệu (Finnhub, Yahoo Finance, CBOE...)
- **Dây chuyền chế biến** = code lấy data, chuẩn hóa, lưu trữ
- **Kho hàng** = nơi lưu trữ data đã xử lý (Redis, database, file)
- **Quầy bán hàng** = API để người dùng và AI lấy data

Hiện tại, hệ thống đã xây dựng được **phần nguyên liệu và dây chuyền đầu vào**, nhưng **kho hàng và quầy bán** còn rất sơ khai.

---

### Những gì đã hoàn thiện ✅

#### A. Tầng lấy dữ liệu (Source Layer)
Đây là phần mạnh nhất của hệ thống hiện tại. Đã có:

| Nhà cung cấp | Loại dữ liệu đã lấy được |
|-------------|--------------------------|
| **Finnhub** | Giá cổ phiếu realtime (WS), lịch sử giá, thông tin công ty, tin tức |
| **Yahoo Finance** | Giá realtime, lịch sử, options chain, báo cáo tài chính, ETF, crypto, forex, futures |
| **CBOE** | Giá cổ phiếu, options chain đầy đủ, chỉ số, futures curve |
| **Stockgrid** | Dữ liệu short volume, dark pool |

**28 loại dữ liệu** đã có schema chuẩn (EquityQuote, EquityHistorical, OptionsChains, BalanceSheet, IncomeStatement, CashFlow, KeyMetrics, CompanyNews, Dividends, CryptoHistorical, CurrencyHistorical, FuturesHistorical, v.v.)

#### B. Tầng truyền tải dữ liệu realtime (Streaming Layer)
- Kết nối WebSocket với Finnhub (tối đa 50 cổ phiếu cùng lúc)
- Cơ chế dự phòng: nếu WebSocket không có data thì tự động chuyển sang chế độ hỏi định kỳ (polling)
- Giới hạn tốc độ thông minh (token bucket rate limiter) để không vượt quota API
- Đường ống dữ liệu: Source → Kafka → Consumer

#### C. Hệ thống hàng đợi tin nhắn (Message Bus - Kafka)
- Gói tin chuẩn hóa (TickMessage) bao gồm mọi thông tin cần thiết
- Hỗ trợ hàng đợi lỗi (Dead Letter Queue - DLQ) khi xử lý thất bại
- Loại trùng lặp tin nhắn (deduplication) qua event_id
- Thử lại tự động khi có lỗi

#### D. Nền tảng kỹ thuật (Foundation)
- Kiến trúc Transform→Extract→Transform (T→E→T): mọi nguồn dữ liệu đều đi qua pipeline chuẩn
- Schema Pydantic với type-safety đầy đủ
- Bất đồng bộ (async) cho phép lấy nhiều dữ liệu cùng lúc
- CLI tương tác cho người dùng

---

### Những gì còn thiếu hoặc chưa hoàn thiện ⚠️

- **Không có nơi lưu trữ data** (không có Redis, không có database time-series, không có file Parquet)
- **Không có API server** để client và AI agent gọi tới
- **Không có MCP server** cho AI agent (Claude, GPT, v.v.) kết nối trực tiếp
- **Không có lớp xử lý dữ liệu** (tổng hợp tick → bar, tính VWAP, phát hiện bất thường)
- **Không có lịch tác vụ** (backfill lịch sử, cập nhật corporate actions định kỳ)
- **Không có điều chỉnh corporate actions** (split, dividend) trong dữ liệu lịch sử
- **Không có giám sát/cảnh báo** khi data bị thiếu hoặc hệ thống lỗi
- Thiếu nhiều nguồn dữ liệu quan trọng (Polygon, Alpaca, FRED, dữ liệu tâm lý thị trường)

---

## 2. Mục tiêu cần đạt

### Mục tiêu 1: Quant Trading & Tự học chơi Stock

Hệ thống cần cung cấp **dữ liệu chất lượng cao** cho:
- **Backtest** (kiểm thử chiến lược trên dữ liệu quá khứ): cần lịch sử sạch, đã điều chỉnh theo corporate actions, không thiếu nến
- **Live trading** (giao dịch thực): cần giá realtime với độ trễ thấp nhất có thể
- **Phân tích thủ công**: cần API đơn giản để tra cứu nhanh từ notebook hoặc terminal
- **Dashboard** theo dõi danh mục: cần stream liên tục và lưu trữ lịch sử trong ngày

### Mục tiêu 2: Phục vụ AI Agentic Systems

Hệ thống cần là **nguồn dữ liệu** cho các mô hình AI:
- **MCP Server** (Model Context Protocol): chuẩn kết nối giữa AI agent và data tools — Claude, GPT có thể gọi trực tiếp
- **REST API** có tài liệu rõ ràng (OpenAPI/Swagger): mọi ngôn ngữ lập trình đều gọi được
- **WebSocket Server**: AI agent theo dõi giá realtime
- **Tool definitions**: hàm được định nghĩa rõ ràng để LLM biết dùng khi nào và dùng như thế nào

---

## 3. Kiến trúc mục tiêu

```
┌─────────────────────────────────────────────────────────────────────┐
│                    TẦNG NGUỒN DỮ LIỆU (Sources)                    │
├──────────────┬──────────────┬──────────────┬────────────────────────┤
│   Finnhub    │   Polygon    │   Alpaca     │  Yahoo Finance / CBOE  │
│   (realtime) │   (realtime) │   (trading)  │  (free, fundamentals)  │
├──────────────┼──────────────┼──────────────┼────────────────────────┤
│     FRED     │  Alpha Vant. │  Binance     │  SEC EDGAR / Stockgrid │
│   (kinh tế)  │  (miễn phí)  │   (crypto)   │  (alternative data)    │
└──────┬───────┴──────┬───────┴──────┬───────┴──────┬─────────────────┘
       │              │              │              │
┌──────▼──────────────▼──────────────▼──────────────▼──────────────┐
│              TẦNG THU THẬP (Producer Workers)                      │
│  • Chuẩn hóa data từ mọi nguồn về chung một định dạng TickMessage │
│  • Kiểm tra hợp lệ: giá âm? timestamp sai? thiếu trường?         │
│  • Tự động chuyển sang nguồn dự phòng khi nguồn chính lỗi        │
└──────────────────────────────┬────────────────────────────────────┘
                               │
┌──────────────────────────────▼────────────────────────────────────┐
│              TẦNG XE BUÝT DỮ LIỆU (Kafka / Redpanda)             │
│  Topics:                                                           │
│  • ticks.equities.AAPL  — mỗi giao dịch của cổ phiếu AAPL       │
│  • bars.1min.MSFT       — nến 1 phút của MSFT (đã tổng hợp)     │
│  • options.chains.SPY   — options chain của SPY                   │
│  • macro.fred.*         — dữ liệu kinh tế vĩ mô từ FRED         │
│  • signals.*            — tín hiệu đã tính (RSI, VWAP, v.v.)    │
└─────────────┬─────────────────────────────────┬───────────────────┘
              │                                 │
┌─────────────▼──────────────┐   ┌─────────────▼──────────────────┐
│  TẦNG XỬ LÝ REALTIME       │   │  TẦNG XỬ LÝ HÀNG LOẠT         │
│  (Speed Layer - Bytewax)    │   │  (Batch Layer - Prefect)        │
│                             │   │                                 │
│  • Gộp tick → bar 1m/5m/1h │   │  • Tải lịch sử nhiều năm       │
│  • Tính VWAP realtime       │   │  • Điều chỉnh split/dividend   │
│  • Phát hiện bất thường     │   │  • Cập nhật báo cáo tài chính  │
│  • Tính tín hiệu kỹ thuật   │   │  • Kiểm tra chất lượng data    │
└─────────────┬──────────────┘   └─────────────┬──────────────────┘
              │                                 │
┌─────────────▼─────────────────────────────────▼──────────────────┐
│                  TẦNG LƯU TRỮ (Serving Layer)                    │
├───────────────────────────────────────────────────────────────────┤
│  🔴 NÓNG — Redis         (giá hiện tại, dưới 1ms, RAM)           │
│  🟡 ẤM   — TimescaleDB   (vài tuần gần đây, ms queries)         │
│  🔵 LẠNH — Parquet/MinIO (lịch sử nhiều năm, file nén rẻ)       │
│  🟣 PHÂN TÍCH — ClickHouse (backtest, analytics phức tạp)        │
└─────────────────────────────┬─────────────────────────────────────┘
                              │
┌─────────────────────────────▼─────────────────────────────────────┐
│                  TẦNG PHỤC VỤ (API Layer)                         │
├──────────────┬──────────────┬──────────────┬──────────────────────┤
│  REST API    │  WebSocket   │  MCP Server  │  Python SDK          │
│  (FastAPI)   │  Server      │  (AI Agent)  │  (dangdatastream)    │
└──────────────┴──────────────┴──────────────┴──────────────────────┘
                              │
┌─────────────────────────────▼─────────────────────────────────────┐
│                  TẦNG NGƯỜI DÙNG (Consumers)                      │
├──────────────┬──────────────┬──────────────┬──────────────────────┤
│  Notebook    │  Live trading│  AI Agent    │  Dashboard           │
│  research    │  bot         │  (Claude/GPT)│  (Streamlit)         │
└──────────────┴──────────────┴──────────────┴──────────────────────┘
```

---

## 4. Phân tích từng lớp — đang thiếu gì

### 4.1 Tầng Nguồn Dữ Liệu — Còn thiếu nhiều nhà cung cấp

**Giải thích**: Mỗi nhà cung cấp có điểm mạnh riêng. Dùng nhiều nguồn giúp có dự phòng và cross-check dữ liệu.

| Nhà cung cấp | Trạng thái | Điểm mạnh | Ưu tiên |
|-------------|-----------|-----------|---------|
| Finnhub | ✅ Có | Realtime WS miễn phí | - |
| Yahoo Finance | ✅ Có | Rộng, miễn phí, fundamentals | - |
| CBOE | ✅ Có | Options chain chính hãng | - |
| Stockgrid | ✅ Có | Short volume, dark pool | - |
| **Polygon.io** | ❌ Thiếu | Tick-level data chất lượng cao, options, crypto | Cao |
| **Alpaca Markets** | ❌ Thiếu | Free realtime + paper trading API | Cao |
| **FRED** | ❌ Thiếu | Dữ liệu kinh tế vĩ mô (lãi suất, CPI, GDP...) | Cao |
| **Alpha Vantage** | ❌ Thiếu | Free tier tốt, indicator có sẵn | Trung bình |
| **Binance/Bybit** | ❌ Thiếu | Crypto realtime chất lượng cao | Trung bình |
| **SEC EDGAR** | ❌ Thiếu | Báo cáo chính thức của công ty Mỹ | Trung bình |
| **Tiingo** | ❌ Thiếu | Giá EOD sạch, tin tức | Thấp |
| **Quandl/Nasdaq** | ❌ Thiếu | Alternative data (hàng hóa, commodities) | Thấp |

---

### 4.2 Tầng Lưu Trữ — Hoàn toàn chưa có

**Giải thích đơn giản**: Hiện tại, mọi data chỉ tồn tại trong thời gian chương trình đang chạy (RAM). Tắt chương trình là mất hết. Không có gì được lưu lại để dùng sau.

#### Redis — "Bảng giá điện tử" (chưa có)

**Redis là gì**: Một cơ sở dữ liệu lưu toàn bộ trong RAM. Truy vấn nhanh hơn 1000 lần so với ổ đĩa.

**Cần dùng để làm gì**:
```python
# Trading bot hỏi: "AAPL đang bao nhiêu tiền?"
# Redis trả lời trong 0.2ms (nhanh hơn 1 cái chớp mắt 500 lần)
redis.get("quote:AAPL")  # → {"price": 185.50, "ts": 1234567890}

# Lưu giá mới nhất sau mỗi tick
redis.setex("quote:AAPL", ttl=60, value=json.dumps(quote))

# Xếp hàng top gainers/losers
redis.zadd("gainers:today", {"AAPL": 3.5, "NVDA": 5.2})
```

**Những gì cần implement**:
- `RedisQuoteStore`: lưu/đọc giá mới nhất của mỗi symbol
- `RedisSessionCache`: cache kết quả API trong session
- `RedisLeaderboard`: top gainers, losers, most active

#### TimescaleDB — "Kho lưu trữ theo thời gian" (chưa có)

**TimescaleDB là gì**: Phần mở rộng của PostgreSQL chuyên tối ưu cho dữ liệu dạng chuỗi thời gian (time-series). Câu truy vấn "cho tôi tất cả nến 1 phút của AAPL trong hôm nay" chạy nhanh gấp 100 lần so với PostgreSQL thông thường.

**Cần dùng để làm gì**:
```sql
-- Lấy nến 5 phút trong 2 ngày gần nhất — trả về trong vài ms
SELECT time_bucket('5 minutes', ts) as bucket,
       first(open, ts), max(high), min(low), last(close, ts), sum(volume)
FROM bars WHERE symbol='AAPL' AND ts > NOW() - INTERVAL '2 days'
GROUP BY bucket ORDER BY bucket;
```

**Những gì cần implement**:
- Schema bảng: `ticks`, `bars_1m`, `bars_5m`, `bars_1h`, `bars_1d`
- `TimescaleWriter`: ghi tick/bar vào database
- `TimescaleReader`: đọc data theo khoảng thời gian
- Continuous aggregate: tự động tổng hợp 1m → 5m → 1h → 1d

#### Parquet + MinIO — "Kho lạnh lịch sử" (chưa có)

**Parquet là gì**: Định dạng file đặc biệt, nén rất tốt (file 10GB → 1GB), đọc rất nhanh theo cột. Thích hợp để lưu nhiều năm lịch sử giá với chi phí thấp.

**MinIO là gì**: Phần mềm giả lập Amazon S3 trên máy của bạn. Không cần trả tiền cho Amazon, cài Docker 1 dòng là xong.

**Những gì cần implement**:
- `ParquetWriter`: ghi DataFrame → file .parquet với partition theo năm/tháng
- `ParquetReader`: đọc file theo khoảng thời gian, filter symbol
- Cấu trúc thư mục: `s3://data/equities/AAPL/2024/01/bars_1d.parquet`

#### ClickHouse — "Bàn phân tích backtest" (tùy chọn)

**ClickHouse là gì**: Database tối ưu cho bài toán "quét hàng tỷ dòng và tính tổng/trung bình/phân vị". Backtest chiến lược 5 năm xong trong vài giây thay vì hàng giờ.

---

### 4.3 Tầng Xử Lý Realtime (Speed Layer) — Chưa có

**Giải thích**: Hiện tại data tick được đọc từ Kafka rồi in ra màn hình. Chưa có ai "chế biến" data đó thành những thứ hữu ích hơn.

**Những gì cần implement**:

| Tính năng | Ý nghĩa |
|-----------|---------|
| **Tổng hợp tick → bar** | Gom 1000 tick trong 1 phút thành 1 nến OHLCV |
| **VWAP realtime** | Giá trung bình theo khối lượng, cập nhật từng giây |
| **Moving Average** | MA5, MA10, MA20, MA50, MA200 cập nhật liên tục |
| **RSI realtime** | Chỉ số sức mạnh tương đối, cập nhật từng tick |
| **Phát hiện bất thường** | Giá tăng >10% trong 1 phút → nghi ngờ data lỗi |
| **Cảnh báo giá** | Khi AAPL vượt $190 → thông báo |

---

### 4.4 Tầng Xử Lý Hàng Loạt (Batch Layer) — Chưa có

**Giải thích**: Đây là các tác vụ chạy theo lịch (mỗi ngày, mỗi tuần), không cần realtime.

**Những gì cần implement**:

| Tác vụ | Lịch chạy | Mô tả |
|--------|-----------|-------|
| **Backfill lịch sử** | 1 lần khi khởi tạo | Tải 5-10 năm giá về lưu vào Parquet |
| **Điều chỉnh corporate actions** | Hàng tuần | Khi có split/dividend, cập nhật lại giá lịch sử |
| **Cập nhật báo cáo tài chính** | Hàng quý | Tải balance sheet, income statement mới nhất |
| **Kiểm tra chất lượng data** | Hàng ngày 7:00 sáng | Phát hiện nến bị thiếu, giá bất thường |
| **Cập nhật danh sách cổ phiếu** | Hàng tuần | Cổ phiếu mới niêm yết, bị hủy niêm yết |

---

### 4.5 Tầng API Phục Vụ — Phần quan trọng nhất đang thiếu

Đây là **"quầy bán hàng"** — nơi trading bot, AI agent, notebook lấy data. Hiện tại chỉ có Python SDK, chưa có server.

#### REST API (FastAPI) — Chưa có

**Giải thích**: Một server HTTP chạy liên tục, bất kỳ chương trình nào (Python, JavaScript, Rust...) đều có thể gọi bằng HTTP request.

```bash
# Ví dụ sau khi có REST API
curl http://localhost:8000/v1/quote/AAPL
# → {"symbol": "AAPL", "price": 185.50, "change": 1.2, ...}

curl "http://localhost:8000/v1/historical/AAPL?start=2024-01-01&interval=1d"
# → [{"date": "2024-01-01", "open": 180, "high": 187, ...}, ...]
```

#### WebSocket Server — Chưa có

**Giải thích**: Thay vì client phải hỏi đi hỏi lại ("AAPL bao nhiêu? AAPL bao nhiêu?"), WebSocket cho phép server tự chủ động gửi khi có data mới.

```python
# Client kết nối 1 lần, server tự gửi mỗi khi có update
async with websockets.connect("ws://localhost:8000/ws/ticks") as ws:
    await ws.send('{"subscribe": ["AAPL", "MSFT"]}')
    async for message in ws:
        print(json.loads(message))  # {"symbol": "AAPL", "price": 185.52, ...}
```

#### MCP Server — Chưa có (quan trọng cho AI Agent)

**MCP là gì**: Model Context Protocol — chuẩn giao tiếp giữa AI (Claude, GPT, v.v.) và các công cụ bên ngoài. Khi Claude được kết nối với MCP server của bạn, Claude có thể tự động gọi hàm lấy data mà không cần bạn copy-paste thủ công.

**Ví dụ sau khi có MCP**:
```
Bạn nói với Claude: "Phân tích cổ phiếu AAPL cho tôi"

Claude tự động:
1. Gọi tool get_quote("AAPL") → lấy giá hiện tại
2. Gọi tool get_historical("AAPL", period="1y") → lấy 1 năm giá
3. Gọi tool get_options_chain("AAPL") → lấy options
4. Phân tích và trả lời bạn

Không cần bạn làm gì thêm!
```

---

### 4.6 Điều Chỉnh Corporate Actions — Cực kỳ quan trọng cho Backtest

**Giải thích tại sao quan trọng**:

Ngày 31/08/2020, Apple chia tách cổ phiếu 4:1. Nghĩa là 1 cổ phiếu $400 thành 4 cổ phiếu $100.

Nếu bạn lấy dữ liệu thô mà không điều chỉnh:
- Ngày 28/08/2020: giá = $499
- Ngày 31/08/2020: giá = $125

→ Biểu đồ có cú "sập" ảo -75% trong 1 đêm → backtest sẽ bị sai hoàn toàn!

Sau khi điều chỉnh:
- Ngày 28/08/2020: giá điều chỉnh = $124.75 (= $499 / 4)
- Ngày 31/08/2020: giá = $125

→ Đường giá liên tục, đúng thực tế kinh tế.

**Những gì cần implement**:
- `CorporateActionsLoader`: tải danh sách split, dividend từ các nguồn
- `PriceAdjuster`: áp dụng hệ số điều chỉnh vào giá lịch sử
- Lưu trữ 2 phiên bản: giá thô (raw) và giá đã điều chỉnh (adjusted)

---

### 4.7 Giám Sát & Cảnh Báo — Chưa có

**Giải thích**: Hệ thống cần tự báo cáo khi có vấn đề.

| Loại cảnh báo | Ý nghĩa |
|--------------|---------|
| **Data gap** | Thiếu 5 nến liên tiếp trong giờ thị trường mở |
| **Latency cao** | Data đến chậm hơn 5 giây so với bình thường |
| **Nguồn dữ liệu lỗi** | Finnhub WebSocket mất kết nối |
| **Kafka lag** | Consumer xử lý không kịp, tin nhắn tồn đọng |

---

## 5. Cấu trúc thư mục đề xuất

```
dangdatastream/
│
├── __init__.py                    (giữ nguyên — public API)
├── get.py                         (giữ nguyên — high-level API)
│
├── source/                        (giữ nguyên — đã tốt)
│   ├── core/
│   ├── providers/
│   │   ├── finnhub/               ✅ Có
│   │   ├── yfinance/              ✅ Có
│   │   ├── cboe/                  ✅ Có
│   │   ├── stockgrid/             ✅ Có
│   │   ├── polygon/               ❌ Cần thêm — tick-level data
│   │   ├── alpaca/                ❌ Cần thêm — free realtime + paper trading
│   │   ├── fred/                  ❌ Cần thêm — dữ liệu kinh tế vĩ mô
│   │   ├── alphavantage/          ❌ Cần thêm — free tier tốt
│   │   └── binance/               ❌ Cần thêm — crypto
│   └── realtime/                  ✅ Có (cần mở rộng cho Polygon, Alpaca WS)
│
├── bus/                           (giữ nguyên — kafka đã tốt)
│   └── kafka_bus.py               ✅ Có
│
├── pipeline/                      ❌ Tầng MỚI — xử lý và biến đổi data
│   ├── __init__.py
│   ├── bar_aggregator.py          Gộp tick → nến OHLCV (1m, 5m, 15m, 1h, 1d)
│   ├── vwap_calculator.py         Tính VWAP (giá trung bình theo khối lượng)
│   ├── indicator_engine.py        RSI, MACD, Bollinger Bands, EMA, SMA realtime
│   ├── anomaly_detector.py        Phát hiện giá bất thường, spike, gap
│   ├── corporate_actions.py       Xử lý split, dividend, rights offering
│   └── data_quality.py            Kiểm tra thiếu data, giá bất hợp lệ
│
├── storage/                       ❌ Tầng MỚI — lưu trữ
│   ├── __init__.py
│   ├── redis_store.py             Lưu giá mới nhất (< 1ms lookup)
│   │                              - RedisQuoteStore: get/set/subscribe giá
│   │                              - RedisLeaderboard: gainers, losers, most active
│   │                              - RedisPubSub: pub/sub channel cho realtime
│   │
│   ├── timescale_store.py         Lưu time-series (vài tuần gần nhất)
│   │                              - TimescaleWriter: ghi tick/bar
│   │                              - TimescaleReader: query theo khoảng thời gian
│   │                              - TimescaleAggregator: continuous aggregate
│   │
│   ├── parquet_store.py           Lưu lịch sử dài hạn (nhiều năm)
│   │                              - ParquetWriter: ghi file theo partition
│   │                              - ParquetReader: đọc file, filter, resample
│   │                              - MinIOClient: upload/download từ MinIO/S3
│   │
│   └── clickhouse_store.py        Analytics engine cho backtest (tùy chọn)
│                                  - ClickHouseWriter: bulk insert
│                                  - ClickHouseQuery: complex aggregation
│
├── batch/                         ❌ Tầng MỚI — tác vụ định kỳ
│   ├── __init__.py
│   ├── backfill.py                Tải lịch sử về lưu vào storage
│   │                              - backfill_equity(symbol, start, end)
│   │                              - backfill_options(symbol, start, end)
│   │                              - backfill_fundamentals(symbol)
│   │
│   ├── corporate_actions_sync.py  Đồng bộ split/dividend định kỳ
│   │                              - fetch_splits(symbol, since)
│   │                              - fetch_dividends(symbol, since)
│   │                              - apply_adjustments(symbol)
│   │
│   ├── data_quality_check.py      Kiểm tra chất lượng data hàng ngày
│   │                              - check_missing_bars(symbol, date)
│   │                              - check_price_anomalies(symbol, date)
│   │                              - generate_quality_report()
│   │
│   └── scheduler.py               Lên lịch chạy các tác vụ trên
│                                  - Dùng APScheduler hoặc Prefect
│
├── api/                           ❌ Tầng MỚI — REST & WebSocket API
│   ├── __init__.py
│   ├── server.py                  Khởi động FastAPI server
│   │
│   ├── routers/
│   │   ├── quotes.py              GET /v1/quote/{symbol}
│   │   │                          GET /v1/quote/batch?symbols=AAPL,MSFT
│   │   │
│   │   ├── historical.py          GET /v1/historical/{symbol}
│   │   │                          ?start=2024-01-01&end=2024-12-31&interval=1d
│   │   │
│   │   ├── options.py             GET /v1/options/{symbol}
│   │   │                          GET /v1/options/{symbol}/greeks
│   │   │                          GET /v1/options/{symbol}/skew
│   │   │
│   │   ├── fundamentals.py        GET /v1/fundamentals/{symbol}/income
│   │   │                          GET /v1/fundamentals/{symbol}/balance
│   │   │                          GET /v1/fundamentals/{symbol}/cashflow
│   │   │                          GET /v1/fundamentals/{symbol}/metrics
│   │   │
│   │   ├── screener.py            POST /v1/screener (lọc cổ phiếu theo tiêu chí)
│   │   │
│   │   ├── macro.py               GET /v1/macro/fred/{series_id}
│   │   │                          GET /v1/macro/rates (lãi suất)
│   │   │                          GET /v1/macro/inflation (CPI, PCE)
│   │   │
│   │   └── health.py              GET /health (kiểm tra server còn sống không)
│   │
│   └── websocket.py               WebSocket endpoint cho realtime
│                                  ws://localhost:8000/ws/ticks
│                                  ws://localhost:8000/ws/bars/1m
│
├── mcp/                           ❌ Tầng MỚI — MCP Server cho AI Agent
│   ├── __init__.py
│   ├── server.py                  MCP server (dùng thư viện mcp của Anthropic)
│   │
│   └── tools/
│       ├── market_tools.py        Công cụ thị trường cho AI agent
│       │   # get_current_price(symbol) — lấy giá hiện tại
│       │   # get_price_history(symbol, period, interval)
│       │   # get_multiple_quotes(symbols: list)
│       │   # search_symbol(query) — tìm kiếm mã cổ phiếu
│       │
│       ├── options_tools.py       Công cụ options cho AI agent
│       │   # get_options_chain(symbol, expiration?)
│       │   # get_options_greeks(symbol, strike, expiration)
│       │   # get_iv_skew(symbol) — phân tích độ nghiêng volatility
│       │   # find_options_strategy(symbol, outlook, budget)
│       │
│       ├── fundamental_tools.py   Công cụ phân tích cơ bản cho AI agent
│       │   # get_income_statement(symbol, period?)
│       │   # get_balance_sheet(symbol, period?)
│       │   # get_key_metrics(symbol) — P/E, EPS, ROE, v.v.
│       │   # get_analyst_targets(symbol) — mục tiêu giá của analyst
│       │   # get_company_news(symbol, days?)
│       │
│       ├── screener_tools.py      Công cụ lọc cổ phiếu cho AI agent
│       │   # screen_stocks(criteria: dict) — lọc theo tiêu chí
│       │   # get_top_gainers(n?) — top tăng mạnh nhất hôm nay
│       │   # get_top_losers(n?)
│       │   # get_most_active(n?)
│       │
│       └── macro_tools.py         Công cụ vĩ mô cho AI agent
│           # get_fed_funds_rate() — lãi suất Fed
│           # get_cpi_history(months?) — lạm phát
│           # get_unemployment_rate()
│           # get_yield_curve() — đường cong lãi suất
│
├── monitoring/                    ❌ Tầng MỚI — giám sát hệ thống
│   ├── __init__.py
│   ├── metrics.py                 Prometheus metrics
│   │                              - data_latency_seconds (độ trễ data)
│   │                              - kafka_consumer_lag (tồn đọng Kafka)
│   │                              - api_request_duration (thời gian API)
│   │                              - source_error_count (lỗi nguồn dữ liệu)
│   │
│   ├── health_check.py            Kiểm tra sức khỏe các thành phần
│   │                              - check_kafka_connection()
│   │                              - check_redis_connection()
│   │                              - check_db_connection()
│   │                              - check_source_api(provider)
│   │
│   └── alerting.py                Gửi cảnh báo khi có vấn đề
│                                  - alert_data_gap(symbol, duration)
│                                  - alert_high_latency(source, latency)
│                                  - alert_source_down(provider)
│
├── producer/                      (giữ nguyên + mở rộng)
│   ├── finnhub_realtime_producer.py ✅ Có
│   ├── polygon_realtime_producer.py ❌ Cần thêm
│   └── alpaca_realtime_producer.py  ❌ Cần thêm
│
├── consumer/                      (giữ nguyên + mở rộng)
│   ├── print_ticks_consumer.py    ✅ Có
│   ├── storage_consumer.py        ❌ Cần thêm — ghi vào Redis + TimescaleDB
│   └── pipeline_consumer.py       ❌ Cần thêm — tính indicator, gửi lại Kafka
│
└── cli/                           (giữ nguyên + mở rộng)
    ├── app.py                     ✅ Có
    └── commands/
        ├── backfill_cmd.py        ❌ Cần thêm — lệnh backfill lịch sử
        ├── serve_cmd.py           ❌ Cần thêm — khởi động API server
        └── status_cmd.py          ❌ Cần thêm — kiểm tra trạng thái hệ thống
```

---

## 6. Danh sách API và hàm cần xây dựng

### 6.1 REST API Endpoints (FastAPI)

```
GET  /health                          Kiểm tra server sống không
GET  /v1/providers                    Liệt kê các nguồn dữ liệu đang hoạt động

--- Giá cổ phiếu ---
GET  /v1/quote/{symbol}               Giá hiện tại của 1 cổ phiếu
GET  /v1/quote/batch                  Giá của nhiều cổ phiếu cùng lúc
                                      ?symbols=AAPL,MSFT,GOOG
GET  /v1/quote/search                 Tìm kiếm mã cổ phiếu
                                      ?q=apple&limit=10

--- Lịch sử giá ---
GET  /v1/historical/{symbol}          Nến OHLCV theo ngày/giờ/phút
                                      ?start=2024-01-01&end=2024-12-31
                                      &interval=1d (1m/5m/15m/1h/1d)
                                      &adjusted=true (có điều chỉnh corporate actions không)

--- Options ---
GET  /v1/options/{symbol}             Toàn bộ options chain
GET  /v1/options/{symbol}/expirations Danh sách ngày hết hạn
GET  /v1/options/{symbol}/chain/{exp} Options của 1 ngày hết hạn cụ thể
GET  /v1/options/{symbol}/greeks      Greeks (delta, gamma, theta, vega) tổng hợp
GET  /v1/options/{symbol}/skew        Phân tích IV skew (nghiêng volatility)

--- Báo cáo tài chính ---
GET  /v1/fundamentals/{symbol}/income    Báo cáo kết quả kinh doanh
GET  /v1/fundamentals/{symbol}/balance   Bảng cân đối kế toán
GET  /v1/fundamentals/{symbol}/cashflow  Báo cáo lưu chuyển tiền tệ
GET  /v1/fundamentals/{symbol}/metrics   Các chỉ số tài chính (P/E, EPS, ROE...)
GET  /v1/fundamentals/{symbol}/profile   Thông tin công ty
GET  /v1/fundamentals/{symbol}/news      Tin tức liên quan đến công ty

--- Lọc cổ phiếu (Screener) ---
POST /v1/screener                     Lọc cổ phiếu theo tiêu chí tùy chỉnh
GET  /v1/screener/gainers             Top tăng giá mạnh nhất hôm nay
GET  /v1/screener/losers              Top giảm giá mạnh nhất hôm nay
GET  /v1/screener/active              Cổ phiếu giao dịch sôi động nhất

--- Chỉ số kinh tế vĩ mô ---
GET  /v1/macro/fred/{series_id}       Dữ liệu từ FRED (Fed, GDP, CPI, v.v.)
GET  /v1/macro/rates                  Lãi suất (Fed funds, SOFR, Treasury yields)
GET  /v1/macro/inflation              Lạm phát (CPI, PCE, PPI)
GET  /v1/macro/yield_curve            Đường cong lãi suất (2y, 5y, 10y, 30y)

--- Dữ liệu thay thế (Alternative) ---
GET  /v1/alt/short_volume/{symbol}    Short volume và dark pool
GET  /v1/alt/insider/{symbol}         Giao dịch của insider (ban lãnh đạo)
```

### 6.2 WebSocket Endpoints

```
ws://localhost:8000/ws/ticks          Stream tick realtime
  → Client gửi: {"subscribe": ["AAPL", "MSFT"]}
  ← Server gửi: {"symbol": "AAPL", "price": 185.50, "volume": 100, "ts": 1234567890}

ws://localhost:8000/ws/bars/1m        Stream nến 1 phút vừa đóng
  → Client gửi: {"subscribe": ["AAPL"]}
  ← Server gửi: {"symbol": "AAPL", "open": 185.0, "high": 186.0, "low": 184.8, "close": 185.5, "volume": 50000, "ts": "..."}

ws://localhost:8000/ws/alerts         Nhận cảnh báo (vượt ngưỡng giá, volume spike)
  → Client gửi: {"alert": {"symbol": "AAPL", "condition": "price > 190"}}
  ← Server gửi: {"symbol": "AAPL", "alert": "price > 190", "price": 190.5, "ts": "..."}
```

### 6.3 MCP Tools (cho AI Agent)

```python
# === NHÓM 1: Dữ liệu thị trường ===

@tool
def get_current_price(symbol: str) -> dict:
    """Lấy giá hiện tại của một cổ phiếu.
    Trả về: price, change, change_percent, volume, timestamp"""

@tool
def get_multiple_prices(symbols: list[str]) -> list[dict]:
    """Lấy giá nhiều cổ phiếu cùng lúc (tối đa 50 symbols)."""

@tool
def get_price_history(
    symbol: str,
    period: str = "1y",          # "1d", "5d", "1mo", "3mo", "1y", "5y"
    interval: str = "1d",        # "1m", "5m", "1h", "1d"
    adjusted: bool = True        # Có điều chỉnh corporate actions không
) -> pd.DataFrame:
    """Lấy lịch sử giá dạng nến OHLCV."""

@tool
def search_symbol(query: str, limit: int = 10) -> list[dict]:
    """Tìm kiếm mã cổ phiếu theo tên công ty hoặc mã ticker.
    Ví dụ: search_symbol('apple') → [{'symbol': 'AAPL', 'name': 'Apple Inc.', ...}]"""

# === NHÓM 2: Phân tích kỹ thuật ===

@tool
def get_technical_indicators(
    symbol: str,
    indicators: list[str] = ["RSI", "MACD", "SMA_20", "EMA_50"],
    period: str = "3mo"
) -> dict:
    """Tính các chỉ báo kỹ thuật (RSI, MACD, MA...) cho cổ phiếu.
    Trả về: dict chứa giá trị hiện tại và lịch sử của mỗi indicator"""

@tool
def get_support_resistance(symbol: str, period: str = "3mo") -> dict:
    """Xác định các mức hỗ trợ (support) và kháng cự (resistance)."""

# === NHÓM 3: Options ===

@tool
def get_options_chain(
    symbol: str,
    expiration: str | None = None  # None = tất cả expiration
) -> dict:
    """Lấy toàn bộ bảng options (call và put) của một cổ phiếu.
    Trả về: danh sách hợp đồng options với strike, bid, ask, volume, greeks"""

@tool
def get_options_greeks_summary(symbol: str) -> dict:
    """Tóm tắt net delta, gamma, vega của toàn bộ outstanding options.
    Hữu ích để hiểu dealer positioning."""

@tool
def get_iv_skew(symbol: str, expiration: str | None = None) -> dict:
    """Phân tích IV skew — so sánh implied volatility của put vs call
    ở các mức strike khác nhau. Cho thấy thị trường lo ngại bên nào hơn."""

@tool
def suggest_options_strategy(
    symbol: str,
    market_outlook: str,    # "bullish", "bearish", "neutral", "volatile"
    max_budget_usd: float
) -> list[dict]:
    """Gợi ý chiến lược options phù hợp với quan điểm thị trường và ngân sách."""

# === NHÓM 4: Phân tích cơ bản ===

@tool
def get_company_overview(symbol: str) -> dict:
    """Tóm tắt tổng quan về công ty: ngành nghề, thị trường, P/E, EPS, v.v."""

@tool
def get_financial_statements(
    symbol: str,
    statement_type: str = "income",  # "income", "balance", "cashflow"
    period: str = "annual"           # "annual", "quarterly"
) -> pd.DataFrame:
    """Lấy báo cáo tài chính của công ty."""

@tool
def get_key_metrics(symbol: str) -> dict:
    """Các chỉ số tài chính quan trọng: P/E, P/B, ROE, ROA, EPS, Debt/Equity."""

@tool
def get_analyst_consensus(symbol: str) -> dict:
    """Đồng thuận của analyst: buy/hold/sell rating và mục tiêu giá."""

@tool
def get_company_news(symbol: str, days: int = 7) -> list[dict]:
    """Tin tức liên quan đến công ty trong N ngày gần nhất."""

# === NHÓM 5: Lọc cổ phiếu ===

@tool
def screen_stocks(criteria: dict) -> list[dict]:
    """Lọc cổ phiếu theo các tiêu chí tùy chỉnh.
    Ví dụ criteria: {
        'min_market_cap': 1e9,      # Vốn hóa tối thiểu 1 tỷ USD
        'max_pe_ratio': 25,          # P/E tối đa 25
        'min_revenue_growth': 0.10,  # Tăng trưởng doanh thu tối thiểu 10%
        'sector': 'Technology'
    }"""

@tool
def get_market_movers(
    category: str = "gainers",  # "gainers", "losers", "active", "52w_high", "52w_low"
    n: int = 20
) -> list[dict]:
    """Lấy danh sách cổ phiếu nổi bật theo tiêu chí (top tăng, top giảm, v.v.)"""

# === NHÓM 6: Vĩ mô ===

@tool
def get_macro_indicator(
    indicator: str  # "fed_funds_rate", "cpi", "unemployment", "gdp_growth"
) -> dict:
    """Lấy chỉ số kinh tế vĩ mô mới nhất từ FRED."""

@tool
def get_yield_curve() -> dict:
    """Đường cong lãi suất Treasury hiện tại (2y, 5y, 10y, 30y).
    Cho thấy kỳ vọng của thị trường về lãi suất tương lai."""

@tool
def compare_stocks(
    symbols: list[str],
    metrics: list[str] = ["price", "pe_ratio", "revenue_growth", "profit_margin"]
) -> pd.DataFrame:
    """So sánh nhiều cổ phiếu trên các tiêu chí được chọn."""
```

### 6.4 Hàm Storage (nội bộ)

```python
# Redis
async def redis_set_quote(symbol: str, quote: dict, ttl: int = 60) -> None
async def redis_get_quote(symbol: str) -> dict | None
async def redis_get_multiple_quotes(symbols: list[str]) -> dict[str, dict]
async def redis_publish_tick(symbol: str, tick: dict) -> None
async def redis_subscribe_ticks(symbols: list[str], callback) -> None

# TimescaleDB
async def timescale_write_tick(tick: TickMessage) -> None
async def timescale_write_bar(bar: dict) -> None
async def timescale_query_bars(symbol, start, end, interval) -> pd.DataFrame
async def timescale_query_latest(symbol, n=1) -> list[dict]

# Parquet
def parquet_write_bars(symbol: str, df: pd.DataFrame) -> str  # trả về đường dẫn file
def parquet_read_bars(symbol: str, start, end) -> pd.DataFrame
def parquet_list_available(symbol: str) -> list[str]
```

---

## 7. Lộ trình triển khai theo thứ tự ưu tiên

### Giai đoạn 1 — Nền tảng lưu trữ (2-3 tuần)
*"Không có ổ để lưu thì mọi data chạy qua hệ thống đều mất"*

- [ ] Cài Docker + Redis (1 dòng lệnh, 30 phút)
- [ ] Viết `storage/redis_store.py` — lưu và đọc giá realtime
- [ ] Cài TimescaleDB (Docker) + tạo schema bảng
- [ ] Viết `storage/timescale_store.py` — ghi/đọc bars
- [ ] Viết `consumer/storage_consumer.py` — consumer Kafka ghi vào Redis + TimescaleDB

### Giai đoạn 2 — REST API (1-2 tuần)
*"Có data rồi thì cần cửa ra để lấy"*

- [ ] Cài FastAPI
- [ ] Viết `api/server.py` + `api/routers/quotes.py`
- [ ] Viết `api/routers/historical.py`
- [ ] Thêm WebSocket server cho ticks realtime
- [ ] Thêm tài liệu tự động (Swagger UI)

### Giai đoạn 3 — MCP Server (1 tuần)
*"Cho AI agent kết nối trực tiếp"*

- [ ] Cài `mcp` library của Anthropic
- [ ] Viết `mcp/server.py`
- [ ] Implement `market_tools.py` (get_price, get_history, search)
- [ ] Implement `fundamental_tools.py`
- [ ] Test kết nối với Claude Desktop

### Giai đoạn 4 — Tầng xử lý (2-3 tuần)
*"Biến raw data thành thông tin hữu ích"*

- [ ] Viết `pipeline/bar_aggregator.py` — tick → bar tự động
- [ ] Viết `pipeline/indicator_engine.py` — RSI, MACD, MA
- [ ] Viết `pipeline/vwap_calculator.py`
- [ ] Viết `pipeline/anomaly_detector.py`

### Giai đoạn 5 — Lưu trữ lạnh + Batch (2-3 tuần)
*"Nền tảng cho backtest"*

- [ ] Cài MinIO (Docker)
- [ ] Viết `storage/parquet_store.py`
- [ ] Viết `batch/backfill.py` — backfill 5 năm lịch sử
- [ ] Viết `pipeline/corporate_actions.py` — xử lý split/dividend
- [ ] Viết `batch/data_quality_check.py`

### Giai đoạn 6 — Mở rộng nguồn dữ liệu (chạy song song)
*"Đa dạng nguồn = dự phòng tốt hơn, data chính xác hơn"*

- [ ] Thêm Polygon.io provider (tick-level data chất lượng cao)
- [ ] Thêm Alpaca Markets (paper trading API)
- [ ] Thêm FRED (dữ liệu kinh tế vĩ mô)
- [ ] Thêm Binance (crypto)

### Giai đoạn 7 — Giám sát (2 tuần)
*"Biết khi nào hệ thống đang gặp vấn đề"*

- [ ] Viết `monitoring/metrics.py` (Prometheus)
- [ ] Cài Grafana (dashboard giám sát)
- [ ] Viết `monitoring/alerting.py` (gửi email/Telegram khi có lỗi)

---

## Tóm tắt

Hệ thống hiện tại của bạn đã có **nền tảng thu thập dữ liệu rất tốt** (tầng Source và Streaming). Điểm mạnh lớn nhất là kiến trúc T→E→T chuẩn, schema Pydantic type-safe, và hỗ trợ nhiều provider.

Để trở thành một data service hoàn chỉnh phục vụ **quant trading và AI agentic**, cần bổ sung theo thứ tự:

```
Hiện tại:   [Source] → [Kafka] → [Print]
Mục tiêu:   [Source] → [Kafka] → [Pipeline] → [Storage] → [API/MCP] → [AI/Bot]
```

Ưu tiên cao nhất hiện tại là **Giai đoạn 1 + 2 + 3** — xây dựng lớp lưu trữ, REST API, và MCP server. Chỉ 3 giai đoạn đó đã đủ để:
- Trading bot lấy giá realtime từ Redis (< 1ms)
- Notebook đọc lịch sử từ REST API
- Claude/GPT gọi trực tiếp vào data service của bạn qua MCP

