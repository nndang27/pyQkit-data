General system design of DATA SERVICE:
┌──────────────────────────────────┐
                          │   SOURCES (multi-vendor)         │
                          ├──────────────────────────────────┤
                          │ Alpaca WS  │ Polygon WS │ IBKR  │
                          │ Binance WS │ Tradier    │ FRED  │
                          └────┬───────────────┬─────────┬───┘
                               │               │         │
                    ┌──────────▼──────┐   ┌────▼────┐    │
                    │  Producer       │   │ Producer │    │
                    │  Workers        │   │ (Failover│    │
                    │  (Python/Rust)  │   │  router) │    │
                    └──────────┬──────┘   └────┬─────┘    │
                               │               │          │
              ╔════════════════▼═══════════════▼══════════▼════╗
              ║   STREAMING BUS — Redpanda / Kafka / NATS      ║
              ║   Topics: ticks.equities.*, bars.*, options.*  ║
              ╚════════╤═══════════════════════════════╤═══════╝
                       │                               │
            ┌──────────▼─────────┐         ┌──────────▼───────────┐
            │  SPEED LAYER       │         │   BATCH LAYER         │
            │  (Stream proc.)    │         │   (Historical loads)  │
            │  Bytewax / Flink   │         │   Prefect / Dagster   │
            │  • Bar aggregation │         │   • Daily backfills   │
            │  • Anomaly detect  │         │   • Corporate actions │
            │  • Real-time alpha │         │   • Fundamental data  │
            └──────────┬─────────┘         └──────────┬───────────┘
                       │                              │
            ┌──────────▼──────────────────────────────▼────────────┐
            │              SERVING LAYER (storage)                  │
            ├───────────────────────────────────────────────────────┤
            │ Hot:    Redis (last quote, < 1s lookup)               │
            │ Warm:   QuestDB / TimescaleDB (1h–30d, ms queries)    │
            │ Cold:   Parquet on S3/MinIO (years, lakehouse)        │
            │ OLAP:   ClickHouse (backtests, analytics)             │
            └───────────────────────┬───────────────────────────────┘
                                    │
                       ┌────────────▼────────────┐
                       │  CONSUMERS               │
                       ├──────────────────────────┤
                       │ • Notebook research      │
                       │ • Live trading bot       │
                       │ • Backtest engine        │
                       │ • Kronos LLM inference   │
                       │ • Dashboard (Streamlit)  │
                       └──────────────────────────┘

---

## Giải thích từng component cho người mới

---

### Nền tảng cần hiểu trước: RAM vs Ổ đĩa

Máy tính có hai nơi lưu thứ gì đó:

**RAM (bộ nhớ tạm)** — giống như bàn làm việc. Đặt tờ giấy lên bàn thì lấy lại rất nhanh, nhưng khi tắt máy thì mọi thứ trên bàn biến mất.

**Ổ đĩa (bộ nhớ vĩnh viễn)** — giống như ngăn kéo. Chậm hơn để lấy ra, nhưng tắt máy vẫn còn nguyên.

Khi bạn chạy một chương trình Python, nó sống trong RAM. Biến `result = [...]` bạn tính được chỉ tồn tại khi chương trình đang chạy. Dừng chương trình là mất. Đó là lý do **xong SOURCE chưa có data dùng được** — data đang nằm trong RAM của một chương trình, chưa được lưu ra đâu cả.

**Process** là một chương trình đang chạy. Ví dụ: `python registry.py` khởi động một process. Nhiều process có thể chạy cùng lúc và độc lập với nhau.

---

### Tại sao cần cả một hệ thống phức tạp như vậy?

Hình dung bạn muốn xây một màn hình trading như Bloomberg Terminal — hiển thị giá realtime, vẽ chart, cho phép đặt lệnh, chạy backtest song song, gửi cảnh báo qua email. Tất cả những việc này cần cùng một nguồn data, nhưng cần theo những cách rất khác nhau:

- Màn hình giá cần data **ngay lập tức, dưới 1 giây**
- Backtest cần **10 năm lịch sử đã được làm sạch**
- Cảnh báo cần **so sánh giá hiện tại với ngưỡng đặt trước**
- Chart cần **bar 1 phút đã được tổng hợp từ tick**

Không có một cái database nào làm tốt tất cả những việc này. Đó là lý do hệ thống được chia thành nhiều lớp.

---

### 0. Từ điển thuật ngữ dùng xuyên suốt

**Tick** — một giao dịch đơn lẻ xảy ra trên sàn. Ví dụ: "AAPL vừa được mua 100 cổ phiếu với giá $185.32 lúc 14:23:05.123". Một cổ phiếu như AAPL có thể có hàng nghìn tick mỗi giây khi thị trường mở.

**Bar (nến)** — tổng hợp nhiều tick trong một khoảng thời gian thành 4 con số: giá mở (Open), cao nhất (High), thấp nhất (Low), giá đóng (Close) — thường gọi tắt là OHLCV (chữ V là Volume — khối lượng giao dịch). Một bar 1 phút gom tất cả tick trong 1 phút lại.

**Quote** — snapshot giá hiện tại của một cổ phiếu: giá mua tốt nhất (bid), giá bán tốt nhất (ask), giá giao dịch gần nhất.

**Subscribe** — đăng ký nhận thông báo mỗi khi có data mới. Giống đăng ký nhận email newsletter, mỗi khi có bài mới là nhận được ngay, không cần vào web kiểm tra.

**VWAP** (Volume Weighted Average Price) — giá trung bình được tính có trọng số theo khối lượng. Giao dịch nhiều cổ thì ảnh hưởng đến giá trung bình nhiều hơn. Trader dùng VWAP để biết họ mua/bán ở mức tốt hay xấu so với cả ngày.

**Backtest** — chạy thử chiến lược trading trên dữ liệu lịch sử để xem nếu áp dụng chiến lược đó trong quá khứ thì lời hay lỗ bao nhiêu.

**Corporate actions** — những sự kiện của công ty ảnh hưởng đến giá cổ phiếu. Ví dụ: Apple chia tách cổ phiếu 4:1 năm 2020 — nghĩa là 1 cổ phiếu $400 trở thành 4 cổ phiếu $100. Dữ liệu lịch sử phải được điều chỉnh lại, không thì biểu đồ sẽ có một cú "sập" ảo.

**Docker** — công cụ đóng gói một phần mềm cùng với tất cả thứ nó cần để chạy vào một "hộp" (container). Thay vì cài Redis theo 10 bước phức tạp, bạn chạy một dòng lệnh Docker là xong.

**Latency** — độ trễ, thời gian từ lúc data được tạo ra đến lúc bạn nhận được.

---

### 1. Producer Worker — "Nhân viên giao hàng"

SOURCE giống như nhà kho của Finnhub/Alpaca — có hàng ở đó, nhưng hàng không tự di chuyển. Producer Worker là **nhân viên giao hàng** chạy liên tục, làm 3 việc:

1. Vào SOURCE lấy data (gọi API, đọc WebSocket)
2. Kiểm tra data trước khi đưa đi (giá có hợp lệ không? timestamp đúng múi giờ chưa? thiếu field không?)
3. Đóng gói chuẩn và giao cho Streaming Bus

**Failover Router** là người quản lý ca: nếu nhân viên giao hàng từ Alpaca báo ốm (API đứt), lập tức điều nhân viên từ Polygon đến thế, không để dây chuyền dừng.

Về mặt kỹ thuật: Producer Worker là một Python process chạy `while True`, bên trong gọi `FinnhubRealtimeManager` nhận `QuoteSnapshot`, rồi gửi vào Kafka.

---

### 2. Streaming Bus — "Bưu điện trung tâm"

Giả sử không có Streaming Bus — mỗi thứ cần data phải tự gọi SOURCE:
- Trading bot gọi Finnhub để lấy giá AAPL
- Dashboard cũng gọi Finnhub để lấy giá AAPL
- Backtest engine cũng gọi Finnhub để lấy giá AAPL

Ba lần gọi, ba kết quả có thể nhận về ở ba thời điểm khác nhau — không đồng nhất. Hơn nữa Finnhub giới hạn 60 lần gọi/phút, dùng cho cả ba là hết ngay.

**Streaming Bus** (Kafka, Redpanda, NATS) giải quyết chuyện này như một bưu điện trung tâm:
- Producer gửi thư (data) đến bưu điện một lần
- Bao nhiêu người muốn đọc thư đó cũng được, bưu điện giữ bản sao và phát cho từng người

Data được sắp xếp vào các **topic** — giống các ngăn thư riêng biệt:
- `ticks.equities.AAPL` — ngăn chứa mọi tick của AAPL
- `bars.1min.MSFT` — ngăn chứa bar 1 phút của MSFT
- `options.chains.SPY` — ngăn chứa options chain của SPY

Trading bot chỉ cần "đăng ký nhận thư" (subscribe) vào ngăn nó quan tâm. Bao giờ có thư mới là nhận được ngay, không cần hỏi đi hỏi lại.

**Redpanda** là phiên bản nhanh hơn và nhẹ hơn của Kafka, tương thích 100% nhưng cài đặt đơn giản hơn nhiều — phù hợp để bắt đầu. **NATS** thậm chí còn nhẹ hơn, dùng khi không cần lưu lại lịch sử message.

---

### 3. Speed Layer — "Chế biến ngay tại dây chuyền"

Data thô từ Streaming Bus như nguyên liệu thô vừa đến xưởng — cần chế biến trước khi dùng. Speed Layer đọc data từ bus và **xử lý ngay lập tức trong vài milli-giây**:

- **Gộp tick thành bar**: 1000 tick trong 1 phút → 1 nến OHLCV
- **Tính VWAP realtime**: cập nhật giá trung bình theo khối lượng từng giây
- **Phát hiện bất thường**: giá đột ngột tăng 50% trong 1 giây → có thể là lỗi data, cần lọc ra
- **Tính tín hiệu trading**: crossing moving average, RSI vượt ngưỡng, v.v.

Kết quả xử lý xong được ghi thẳng vào Serving Layer (để lưu) hoặc đẩy lên topic mới trên bus (để các component khác nhận tiếp).

**Bytewax** và **Flink** là các framework chuyên để làm việc này — chúng đọc liên tục từ Kafka, xử lý từng message theo thứ tự, đảm bảo không bỏ sót.

---

### 4. Batch Layer — "Công việc chạy ban đêm"

Một số công việc không cần làm ngay — làm theo lịch là đủ, giống như giặt quần áo không cần làm ngay từng cái, gom lại cuối ngày bỏ máy một lần:

- **Backfill lịch sử** — tải về 10 năm giá cổ phiếu để phục vụ backtest. Làm một lần, không cần làm lại trừ khi muốn thêm data mới nhất.
- **Corporate actions** — hàng tuần kiểm tra xem có cổ phiếu nào chia tách, trả cổ tức không, rồi điều chỉnh lại giá lịch sử cho đúng.
- **Báo cáo tài chính** — sau mỗi mùa earnings (3 tháng một lần), tải về doanh thu, lợi nhuận, nợ của các công ty.
- **Data quality** — mỗi sáng tự động quét xem hôm qua có thanh nào bị thiếu, giá nào bất thường không.

**Prefect** và **Dagster** là công cụ để lên lịch và điều phối các công việc này — giống Google Calendar nhưng dành cho code, có thể đặt "chạy mỗi ngày lúc 7 giờ sáng", "chạy mỗi thứ 2", "nếu thất bại thì gửi email cảnh báo".

---

### 5. Serving Layer — "Tủ lạnh 4 ngăn"

Đây là nơi lưu trữ cuối cùng. Không dùng một database duy nhất vì mỗi loại câu hỏi cần một cách lưu khác nhau để trả lời nhanh:

**Ngăn đá — Redis** (dưới 1 mili-giây)
Redis là database lưu **hoàn toàn trong RAM**. Lấy data nhanh như lấy thứ gì đó đang cầm trên tay. Dùng để lưu giá hiện tại của mỗi cổ phiếu — trading bot hỏi "AAPL đang giá bao nhiêu?" phải trả lời trong vài trăm micro-giây. Nhược điểm: đắt (RAM tốn tiền hơn ổ đĩa nhiều), và mất điện là mất data, nên chỉ lưu thứ có thể tái tạo được.

**Ngăn mát — TimescaleDB / QuestDB** (vài mili-giây)
Đây là database chuyên cho **dữ liệu theo thời gian** (time-series). Thay vì lưu như bảng thông thường, nó lưu tối ưu cho câu hỏi kiểu "cho tôi tất cả bar 1 phút của AAPL từ 9 giờ sáng đến 3 giờ chiều hôm nay". Dùng để lưu vài tuần gần nhất phục vụ chart và analytics realtime. QuestDB và TimescaleDB đều là phần mở rộng của SQL, biết SQL là dùng được ngay.

**Kho lạnh — Parquet trên S3 / MinIO** (vài giây)
Parquet là định dạng file nén rất hiệu quả cho dữ liệu dạng bảng — file 10GB có thể nén còn 1GB và đọc nhanh hơn CSV nhiều lần. S3 là dịch vụ lưu file của Amazon (trả tiền theo dung lượng), MinIO là bản tự host miễn phí có giao diện giống S3. Dùng để lưu toàn bộ lịch sử nhiều năm — rẻ, bền, đọc chậm hơn nhưng không ai cần lịch sử 5 năm trong 1 mili-giây.

**Bàn phân tích — ClickHouse** (dưới 1 giây cho query phức tạp)
ClickHouse là database kiểu **OLAP** (Online Analytical Processing) — tối ưu cho việc tổng hợp số liệu lớn. Câu hỏi như "trong 3 năm qua, chiến lược momentum có lãi bao nhiêu mỗi tháng, phân theo sector?" cần quét hàng tỷ dòng — ClickHouse làm việc này trong vài giây trong khi database thông thường mất hàng giờ.

---

### Luồng data từ đầu đến cuối — ví dụ cụ thể

Giả sử AAPL vừa có một giao dịch trên sàn lúc 14:23:05:

```
1. Finnhub WebSocket nhận được tick: AAPL $185.50, 200 cổ, lúc 14:23:05.123
   └─ SOURCE (FinnhubWSClient) nhận và tạo QuoteSnapshot

2. Producer Worker lấy QuoteSnapshot, kiểm tra hợp lệ,
   đóng gói thành message chuẩn

3. Đẩy vào Streaming Bus, topic: ticks.equities.AAPL

4. Speed Layer đọc topic này:
   - Cộng tick vào bar 1 phút đang tính dở
   - Cập nhật VWAP
   - Kiểm tra có anomaly không
   → Khi hết phút: ghi bar hoàn chỉnh vào TimescaleDB
   → Đồng thời cập nhật giá mới nhất vào Redis

5. Trading bot hỏi Redis: "AAPL giá bao nhiêu?" → nhận về $185.50 trong 0.2ms
   Dashboard đọc TimescaleDB: "bar 1 phút gần nhất?" → vẽ nến mới trên chart

6. Cuối ngày, Batch Layer chạy:
   - Ghi bar ngày AAPL vào Parquet trên S3
   - Kiểm tra corporate actions
   - Cập nhật database báo cáo tài chính
```

---

### Thứ tự build thực tế

Không cần build tất cả cùng lúc. Thứ tự từ đơn giản đến phức tạp:

| Bước | Component | Khi nào cần |
|------|-----------|-------------|
| 1 | **Producer Worker** | Ngay — để SOURCE có thể đẩy data đi |
| 2 | **Streaming Bus** (Redpanda) | Ngay — 1 dòng Docker để chạy local |
| 3 | **Serving Layer Hot** (Redis) | Ngay — để trading bot đọc giá realtime |
| 4 | **Serving Layer Warm** (TimescaleDB) | Khi cần chart lịch sử trong ngày |
| 5 | **Speed Layer** | Khi cần tự động tổng hợp tick thành bar |
| 6 | **Batch Layer** | Khi cần backtest với lịch sử nhiều năm |
| 7 | **Serving Layer Cold** (S3 + Parquet) | Khi data đủ lớn cần lưu trữ rẻ dài hạn |
