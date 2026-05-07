Vendor APIs]  ←── biên ngoài, không kiểm soát
│
│  giao thức riêng (REST/WS/Socket/FIX)
▼
[Vendor Client]  ←── thư viện chính chủ hoặc OSS (alpaca-py, ib_async, polygon-api-client, ccxt…)
│
│  raw data theo schema vendor
▼
[Source Adapter / Fetcher]   ←── CODE CỦA BẠN, implement abstract interface
│
│  data đã chuẩn hoá (Tick/Quote/Bar/...) theo Schema chuẩn của bạn
▼
[Producer Worker]  ←── component tiếp theo (Claude vẽ ở tầng dưới)

**Vai trò của SOURCE component:**

Một adapter “quant-grade” cho 1 vendor cần lo 7 việc:

1. **Kết nối & xác thực**: API key/OAuth/TWS login, refresh token, secret rotation.
2. **Khám phá tài sản**: `list_symbols()`, `list_exchanges()`, `get_contract_details()` — phục vụ Symbol Master.
3. **Lấy lịch sử (pull)**: `get_bars(symbol, interval, from, to)`, `get_trades(...)`, `get_options_chain(...)`.
4. **Stream realtime (push)**: subscribe/unsubscribe theo symbol, nhận tick/quote/trade qua WS hoặc binary socket.
5. **Bắt buộc tuân thủ rate limit/pacing**: token bucket, queue request, throttle.
6. **Chuẩn hoá schema**: map field vendor → schema chuẩn (timestamp UTC nano, symbol canonical, type tag).
7. **Health & telemetry**: report `is_connected`, `last_msg_ts`, `error_rate`, `lag_ms` cho failover router dùng.

Bạn để ý 7 việc này **không phụ thuộc vendor** — đó là dấu hiệu rõ ràng để rút thành interface (sẽ nói ở phần 5).

### 3. Functional Requirements riêng cho lớp SOURCES

| FR     | Mô tả                                                                 | Tại sao cần                                                                 |
|--------|----------------------------------------------------------------------|------------------------------------------------------------------------------|
| FR-S1  | Plug-in registry: thêm vendor = cài 1 package, không sửa core       | Mục tiêu “framework” của bạn                                                |
| FR-S2  | Cùng lúc hỗ trợ pull (REST) và push (WS/FIX) trên cùng 1 vendor     | Vendor thường có cả 2; backfill cần REST, live cần WS                       |
| FR-S3  | Subscribe theo `topic = (asset_class, symbol, data_type)`           | Producer Workers downstream consume theo topic                              |
| FR-S4  | Replay/gap-fill: khi WS reconnect, gọi REST để lấp khoảng trống     | Mất 1 phút WS = mất tick, không chấp nhận được                              |
| FR-S5  | Symbology mapping: vendor-specific symbol ↔ canonical id            | BRK.B (Polygon) vs BRK B (IBKR) phải trỏ về 1 instrument                    |
| FR-S6  | Calendar awareness: biết phiên đóng/mở của exchange                 | Không gọi WS lúc closed; đánh dấu bar pre/post-market                       |
| FR-S7  | Rate limit & quota tracking per credential                          | Tránh ban (IBKR pacing 60 req/10min, Polygon plan-based)                    |
| FR-S8  | Auth & secret loading từ vault/env, không hard-code                 | Bảo mật, đa môi trường                                                      |
| FR-S9  | Cấu hình runtime: enable/disable vendor không restart               | Quan trọng khi failover                                                     |
| FR-S10 | Capability discovery: adapter tự khai báo “tôi hỗ trợ options? historical từ năm nào? interval tối thiểu?” | Failover router dùng để chọn route đúng                                     |