  Đây là toàn bộ bức tranh với code hiện tại và những gì cần thêm:
                                                                                                                                                          
  ╔══════════════════════════════════════════════════════════════╗                                                                                        
  ║                   KAFKA TOPICS (ổ đĩa)                      ║                                                                                         
  ║                                                              ║                                                                                        
  ║  ticks.equities.AAPL   [0][1][2][3][4]...[18423]            ║
  ║  ticks.equities.MSFT   [0][1][2]...[9021]                   ║                                                                                         
  ║  bars.1m.AAPL          [0][1][2]...[390]   ← 390 nến/ngày  ║                                                                                          
  ║  bars.5m.AAPL          [0][1]...[78]                        ║                                                                                         
  ║  bars.1d.AAPL          [0][1]...[252]      ← 252 ngày/năm  ║                                                                                          
  ║  options.chains.SPY    [0][1]...[48]                        ║                                                                                         
  ║  signals.rsi.AAPL      [0][1]...[390]                       ║                                                                                         
  ║  dlq.ticks.equities.*  [...]               ← lỗi            ║                                                                                         
  ╚══════════════════════════════════════════════════════════════╝                                                                                        
          ↑ ↑ ↑ ghi vào                    ↓ ↓ ↓ đọc ra                                                                                                   
                                                                                                                                                          
  PRODUCERS (ghi vào Kafka)                                                                                                                               
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  PRODUCER 1: FinnhubRealtimeProducer   ✅ ĐÃ CÓ            │
  │  File: producer/finnhub_realtime_producer.py                │                                                                                         
  │  Làm gì: Nhận QuoteSnapshot từ Finnhub WS                  │                                                                                          
  │  → ghi vào: ticks.equities.{SYMBOL}                        │                                                                                          
  │  Chạy: liên tục 24/7, on_quote() mỗi khi có tick mới       │                                                                                          
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  PRODUCER 2: BarAggregatorProducer     ❌ CẦN XÂY           │                                                                                         
  │  File: producer/bar_aggregator_producer.py                  │                                                                                         
  │  Làm gì: Đọc ticks.equities.* → gộp thành nến OHLCV        │
  │  → ghi vào: bars.1m.{SYMBOL}, bars.5m.*, bars.1h.*         │                                                                                          
  │  Đặc biệt: vừa là CONSUMER (đọc tick) vừa là PRODUCER      │                                                                                          
  │  (ghi bar) — pattern này gọi là "stream processor"         │                                                                                          
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  PRODUCER 3: OptionsProducer           ❌ CẦN XÂY           │
  │  File: producer/options_producer.py                         │                                                                                         
  │  Làm gì: Poll CBOE/Yahoo mỗi 5 phút                        │
  │  → ghi vào: options.chains.{SYMBOL}                         │                                                                                         
  │  Chạy: theo lịch (không realtime)                           │                                                                                         
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  PRODUCER 4: SignalProducer            ❌ CẦN XÂY           │
  │  File: producer/signal_producer.py                          │                                                                                         
  │  Làm gì: Đọc bars.1m.* → tính RSI, MACD, VWAP             │
  │  → ghi vào: signals.rsi.*, signals.macd.*                   │                                                                                         
  │  Cũng là stream processor (consumer + producer)             │
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  PRODUCER 5: BackfillProducer          ❌ CẦN XÂY           │                                                                                         
  │  File: batch/backfill_producer.py                           │                                                                                         
  │  Làm gì: Tải lịch sử từ Yahoo/Polygon → đẩy vào Kafka      │
  │  → ghi vào: bars.1d.{SYMBOL} (bulk, chạy 1 lần)            │                                                                                          
  │  Chạy: 1 lần khi setup, hoặc hàng ngày để cập nhật         │                                                                                          
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  CONSUMERS (đọc từ Kafka)                                                                                                                                
                  
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  CONSUMER 1: PrintTicksConsumer        ✅ ĐÃ CÓ (debug)    │
  │  File: consumer/print_ticks_consumer.py                     │                                                                                         
  │  Đọc từ: ticks.equities.*                                   │                                                                                         
  │  Làm gì: In ra màn hình — chỉ dùng để debug                │                                                                                          
  │  Group ID: "debug-consumer"                                  │                                                                                        
  └─────────────────────────────────────────────────────────────┘
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐
  │  CONSUMER 2: StorageConsumer           ❌ QUAN TRỌNG NHẤT   │                                                                                         
  │  File: consumer/storage_consumer.py                         │                                                                                         
  │  Đọc từ: ticks.equities.*, bars.1m.*, bars.1d.*            │
  │  Làm gì:                                                    │                                                                                         
  │    - Ghi tick mới nhất → Redis (< 1ms lookup)              │                                                                                          
  │    - Ghi bar vào → TimescaleDB (query theo thời gian)       │                                                                                         
  │    - Ghi bar ngày → Parquet/MinIO (lưu trữ dài hạn)        │                                                                                          
  │  Group ID: "storage-writer"                                  │                                                                                        
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  CONSUMER 3: AlertConsumer             ❌ CẦN XÂY           │
  │  File: consumer/alert_consumer.py                           │                                                                                         
  │  Đọc từ: ticks.equities.*, signals.*                        │
  │  Làm gì: So sánh với ngưỡng → gửi email/Telegram           │                                                                                          
  │  Group ID: "alert-consumer"                                  │                                                                                        
  └─────────────────────────────────────────────────────────────┘                                                                                         
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐                                                                                         
  │  CONSUMER 4: LiveTradingBotConsumer    ❌ TƯƠNG LAI          │
  │  File: trong trading bot service khác                        │                                                                                        
  │  Đọc từ: ticks.equities.*, signals.*                        │                                                                                         
  │  Làm gì: Ra lệnh mua/bán dựa trên signal                   │                                                                                          
  │  Group ID: "live-trading-bot"                               │                                                                                         
  └─────────────────────────────────────────────────────────────┘
                                                                                                                                                          
  ┌─────────────────────────────────────────────────────────────┐
  │  CONSUMER 5: WebSocketBroadcastConsumer ❌ CẦN XÂY          │                                                                                         
  │  File: api/websocket.py (bên trong FastAPI)                 │                                                                                         
  │  Đọc từ: ticks.equities.*, bars.1m.*                        │                                                                                         
  │  Làm gì: Forward tick/bar ra WebSocket cho browser/client  │                                                                                          
  │  Group ID: "ws-broadcaster"                                  │                                                                                        
  └─────────────────────────────────────────────────────────────┘                                                                                         
   