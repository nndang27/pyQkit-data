Producer Worker — Đối chiếu CLAUDE.md với Code

  CLAUDE.md mô tả Producer làm 3 việc chính + 1 cơ chế Failover. Dưới đây là từng vai trò ánh xạ vào code cụ thể.

  ---
  Vai trò 1 — "Vào SOURCE lấy data (gọi API, đọc WebSocket)"

  Producer có 2 cách lấy data từ Finnhub, tương ứng 2 file:

  Cách A — WebSocket (ws_client.py) — "Nghe điện thoại liên tục"

  ws_client.py:22
  WS_URL = "wss://ws.finnhub.io"
  Đây là địa chỉ cổng WebSocket của Finnhub — nơi Producer kết nối vào để nghe data theo thời gian thực.

  ws_client.py:115-128  →  hàm _run()
  Đây là vòng lặp mở kết nối WebSocket. Sau khi kết nối thành công, dòng 126–127 gửi lại danh sách đăng ký (re-subscribe) để Finnhub biết cần
  gửi giá của những cổ phiếu nào:
  for sym in list(self._subscribed):
      await self._send({"type": "subscribe", "symbol": sym})

  ws_client.py:139-147  →  hàm _listen()
  Vòng lặp đọc từng tin nhắn đến từ WebSocket. Mỗi khi Finnhub có giao dịch mới, tin nhắn được đẩy về đây.

  ws_client.py:149-170  →  hàm _handle()
  Giải mã JSON thô từ Finnhub. Finnhub gửi về dạng:
  {"type": "trade", "data": [{"s": "AAPL", "p": 185.5, "t": 1234567890000}]}
  Dòng 155 lọc ra chỉ xử lý tin loại "trade", bỏ qua "ping", "error":
  if payload.get("type") != "trade":
      return
  Dòng 159–165 chuyển từng trade thô thành QuoteSnapshot — cấu trúc dữ liệu chuẩn nội bộ:
  snapshot = QuoteSnapshot(
      symbol=trade.get("s", ""),
      price=trade.get("p", 0.0),
      timestamp=trade.get("t"),
      source="ws",          # đánh dấu nguồn là WebSocket
  )

  Cách B — Polling (poller.py) — "Hỏi định kỳ thay vì nghe liên tục"

  poller.py:32
  FINNHUB_QUOTE_URL = "https://finnhub.io/api/v1/quote"
  URL API polling — Producer gọi endpoint này định kỳ để hỏi giá.

  poller.py:116-141  →  hàm _loop()
  Vòng lặp xoay qua từng symbol theo lượt. Dòng 127 tính khoảng cách giữa 2 lần hỏi để không vượt quota:
  per_symbol_wait = max(min_gap, self.interval / max(len(symbols), 1))                                                                          
   
  poller.py:143-169  →  hàm _fetch()                                                                                                            
  Gọi HTTP GET thực sự đến Finnhub. Dòng 146–150 gửi request, dòng 153 nhận JSON về.
                                                                                                                                                
  rate_limiter.py:7-34  →  class TokenBucket                
  "Bình token" kiểm soát tốc độ gọi API — mỗi lần trước khi gọi HTTP, poller phải xin 1 token (dòng poller.py:132: await                        
  self._bucket.acquire()). Nếu hết token thì tự động chờ đủ lâu trước khi tiếp tục. Đây là cơ chế tránh bị Finnhub khóa tài khoản vì gọi quá    
  nhanh.
                                                                                                                                                
  ---                                                       
  Vai trò 2 — "Kiểm tra data trước khi đưa đi"
                                                                                                                                                
  CLAUDE.md mô tả: "giá có hợp lệ không? timestamp đúng múi giờ chưa? thiếu field không?"
                                                                                                                                                
  Code hiện tại có 2 điểm kiểm tra, nhưng chưa đủ so với mô tả:                                                                                 
                                                                                                                                                
  Kiểm tra đang có:                                                                                                                             
                                                            
  poller.py:151-154                                                                                                                             
  if resp.status != 200:
      return None                        # HTTP lỗi → bỏ qua                                                                                    
  if not data or data.get("c", 0) == 0:                     
      return None                        # Giá = 0 hoặc data rỗng → bỏ qua                                                                      
  Kiểm tra HTTP status code và giá bằng 0 (thường xảy ra ngoài giờ giao dịch).                                                                  
                                                                                                                                                
  ws_client.py:166                                                                                                                              
  if self._on_trade and snapshot.symbol:                    
  Chỉ xử lý khi symbol không rỗng — tránh gửi tick vô danh vào hệ thống.                                                                        
                                                                                                                                                
  ⚠️  Kiểm tra còn thiếu (chênh lệch với CLAUDE.md):
                                                                                                                                                
  ┌───────────────────────────────────────┬─────────────────────────────────────────────────────────────────────────────────────────┐           
  │            CLAUDE.md mô tả            │                                  Trạng thái trong code                                  │           
  ├───────────────────────────────────────┼─────────────────────────────────────────────────────────────────────────────────────────┤           
  │ Timestamp đúng múi giờ chưa?          │ ❌ Không kiểm tra — timestamp từ Finnhub (Unix ms) được nhận nguyên gốc, không validate │
  ├───────────────────────────────────────┼─────────────────────────────────────────────────────────────────────────────────────────┤
  │ Thiếu field không?                    │ ❌ Không kiểm tra — change, high, low, open đều là None khi từ WS source                │           
  ├───────────────────────────────────────┼─────────────────────────────────────────────────────────────────────────────────────────┤           
  │ Giá có nằm trong khoảng hợp lý không? │ ❌ Không kiểm tra — không có giới hạn trên/dưới                                         │           
  └───────────────────────────────────────┴─────────────────────────────────────────────────────────────────────────────────────────┘           
                                                            
  Cụ thể, dòng ws_client.py:162 có comment thú vị:                                                                                              
  # WS trades don't carry change/high/low — leave as None   
  Nghĩa là data từ WebSocket thiếu nhiều trường so với data từ polling, nhưng hệ thống không cảnh báo hay bổ sung — cứ thế gửi đi.              
                                                                                                                                                
  ---                                                                                                                                           
  Vai trò 3 — "Đóng gói chuẩn và giao cho Streaming Bus"                                                                                        
                                                                                                                                                
  Đây là bước quan trọng nhất của Producer. Thực hiện ở 2 lớp:
                                                                                                                                                
  Lớp 1 — Chuyển QuoteSnapshot → TickMessage (finnhub_realtime_producer.py:26-52)
                                                                                                                                                
  producer.py:26-52  →  hàm snapshot_to_tick_message()      
                                                                                                                                                
  def snapshot_to_tick_message(snap: QuoteSnapshot) -> TickMessage:
      symbol = snap.symbol.upper()          # dòng 27 — chuẩn hóa chữ hoa                                                                       
      ts_event = snap.timestamp             # dòng 28 — giữ lại timestamp gốc của giao dịch                                                     
      ts_ingest = int(time.time())          # dòng 29 — thêm timestamp lúc HỆ THỐNG nhận được                                                   
                                                                                                                                                
      payload = { ... }                     # dòng 31–39 — gom tất cả trường giá vào 1 dict                                                     
      event_id = f"{symbol}:{ts_event}:{snap.source}"  # dòng 40 — tạo ID duy nhất                                                              
                                                                                                                                                
  event_id có vai trò chống trùng lặp — nếu cùng 1 giao dịch đến từ 2 nguồn hoặc 2 lần, consumer sẽ nhận ra và bỏ qua lần sau.                  
                                                                                                                                                
  Lớp 2 — Định nghĩa chuẩn TickMessage (kafka_bus.py:25-48)                                                                                     
                                                            
  kafka_bus.py:25-34  →  @dataclass TickMessage                                                                                                 
  Đây là "phong bì tiêu chuẩn" mọi data đều phải vào trước khi gửi đi — bất kể data đến từ Finnhub, Polygon hay bất kỳ nguồn nào:               
                                                                                                                                                
  @dataclass(frozen=True)                                                                                                                       
  class TickMessage:                                                                                                                            
      type: str          # loại data: "tick.equities"       
      version: int       # version schema — để consumer biết cách đọc                                                                           
      ts_ingest: int     # thời điểm hệ thống nhận (để đo độ trễ)                                                                               
      ts_event: int      # thời điểm giao dịch thực sự xảy ra trên sàn                                                                          
      source: str        # "ws" hoặc "poll" — biết data đến từ đâu                                                                              
      instrument_id: str # "AAPL", "MSFT"...                                                                                                    
      payload: dict      # nội dung data thực tế                                                                                                
      event_id: str      # ID duy nhất để chống trùng lặp                                                                                       
                                                                                                                                                
  kafka_bus.py:36-48  →  hàm to_bytes()                     
  Chuyển TickMessage thành JSON bytes để truyền qua Kafka:                                                                                      
  def to_bytes(self) -> bytes:                                                                                                                  
      envelope = { ... }      
      return json.dumps(envelope, separators=(",", ":")).encode("utf-8")                                                                        
                                                            
  ---                                                                                                                                           
  Vai trò 4 — "Giao cho Streaming Bus" (Kafka)
                                                                                                                                                
  Kết nối callback → publish (producer.py:63-65)            
                                                                                                                                                
  producer.py:63-65
  Đây là điểm nối giữa việc nhận data và gửi đi:                                                                                                
  def on_quote(snap: QuoteSnapshot) -> None:                                                                                                    
      msg = snapshot_to_tick_message(snap)  # đóng gói                                                                                          
      producer.publish(msg)                  # giao cho Kafka                                                                                   
  Hàm on_quote được đăng ký làm callback — mỗi khi FinnhubRealtimeManager nhận được tick mới, hàm này được gọi tự động.                         
                                                                                                                       
  Gửi vào đúng topic (kafka_bus.py:136-149)                                                                                                     
                                                                                                                                                
  kafka_bus.py:89-94  →  hàm topic_for_equity_tick()                                                                                            
  def topic_for_equity_tick(symbol: str, ...) -> str:                                                                                           
      if cfg.tick_topic_mode == "asset_class":              
          return "ticks.equities"         # tất cả cổ phiếu vào 1 topic chung                                                                   
      return f"ticks.equities.{symbol}"  # mỗi cổ phiếu 1 topic riêng → "ticks.equities.AAPL"
                                                                                                                                                
  kafka_bus.py:149                                                                                                                              
  self._producer.produce(topic=topic, key=key, value=msg.to_bytes(), callback=_delivery_cb)                                                     
  Đây là lệnh thực sự gửi bytes vào Kafka. key=symbol giúp Kafka phân phối đồng đều các cổ phiếu ra nhiều partition.                            
                                                                                                                                                
  Cấu hình độ tin cậy gửi (kafka_bus.py:116-131)            
                                                                                                                                                
  kafka_bus.py:121-124                                      
  "enable.idempotence": True,   # gửi đúng 1 lần, không gửi 2 lần                                                                               
  "acks": "all",                # chờ tất cả replica xác nhận mới thôi                                                                          
  "retries": 100000,            # thử lại nhiều lần nếu thất bại                                                                                
  Cấu hình này đảm bảo không mất tin nhắn — dù mạng chập chờn, Kafka cũng sẽ nhận được đủ.                                                      
                                                                                                                                                
  ---                                                                                                                                           
  Vai trò 5 — "Chạy liên tục (while True)"                                                                                                      
                                                                                                                                                
  CLAUDE.md nói: "Producer Worker là một Python process chạy while True"
                                                                                                                                                
  producer.py:72-74                                         
  while True:                                                                                                                                   
      await asyncio.sleep(5)                                
      producer.poll_delivery_callbacks()   # kiểm tra Kafka đã nhận tin chưa
                                                                            
  Đây là vòng lặp chính giữ cho process không thoát. Cứ 5 giây, nó hỏi Kafka một lần: "Các tin tôi gửi lúc nãy đã đến chưa?"                    
                                                                                                                                                
  producer.py:80-81  →  hàm main()                                                                                                              
  def main() -> None:                                                                                                                           
      asyncio.run(run_realtime_producer())                                                                                                      
  Đây là entry point — khi bạn gõ lệnh dangdatastream-producer-finnhub trong terminal, Python gọi hàm này, tạo event loop và chạy mãi không
  dừng.                                                                                                                                         
                                                                                                                                                
  ---
  Vai trò 6 — "Failover Router"                                                                                                                 
                                                            
  CLAUDE.md mô tả: "nếu nhân viên từ Alpaca báo ốm, lập tức điều nhân viên từ Polygon đến thế"
                                                                                                                                                
  Code hiện tại implement một dạng failover hẹp hơn — không phải giữa Alpaca/Polygon mà là giữa WebSocket và Polling trong cùng 1 nhà cung cấp  
  (Finnhub):                                                                                                                                    
                                                                                                                                                
  subscriber.py:56-61  →  hàm _route_symbol()               
  async def _route_symbol(self, symbol: str) -> None:
      if self._ws.can_add:                          # Còn slot WS không? (giới hạn 50)
          ok = await self._ws.subscribe(symbol)                                                                                                 
          if ok:                                                                                                                                
              return                                 # OK → dùng WebSocket (ưu tiên 1)                                                          
      self._poller.subscribe(symbol, self._dispatch) # Fallback → dùng polling (ưu tiên 2)                                                      
                                                                                                                                                
  ws_client.py:62-67  →  property can_add                                                                                                       
  @property                                                                                                                                     
  def can_add(self) -> bool:                                                                                                                    
      return self.symbol_count < MAX_SYMBOLS  # MAX_SYMBOLS = 50 (giới hạn free tier)                                                           
  Khi đã có 50 cổ phiếu trên WebSocket, mọi cổ phiếu tiếp theo tự động rơi xuống chế độ polling.
                                                                                                                                                
  ws_client.py:129-136  →  reconnect logic trong _run()                                                                                         
  except Exception as exc:                                                                                                                      
      log.warning("Finnhub WS error: %s — reconnecting in %ds", exc, _RECONNECT_DELAY)                                                          
      if self._running:                                                                                                                         
          await asyncio.sleep(_RECONNECT_DELAY)   # 5s sau thử lại                                                                              
  Khi WebSocket bị ngắt (mạng tệ, Finnhub restart), hệ thống tự kết nối lại sau 5 giây — không cần can thiệp thủ công.
                                                                                                                                                
  ---                                                                                                                                           
  ⚠️  Điểm chênh lệch so với mô tả trong CLAUDE.md                                                                                               
                                                                                                                                                
  ┌─────────────────────────────────────────────────────────────┬──────────────────────────────────────────────────┐                            
  │                       Mô tả CLAUDE.md                       │                Thực tế trong code                │                            
  ├─────────────────────────────────────────────────────────────┼──────────────────────────────────────────────────┤
  │ Failover giữa các nhà cung cấp khác nhau (Alpaca → Polygon) │ ❌ Chỉ failover trong nội bộ Finnhub (WS → poll) │                            
  ├─────────────────────────────────────────────────────────────┼──────────────────────────────────────────────────┤
  │ Kiểm tra timestamp đúng múi giờ                             │ ❌ Chưa có — timestamp giữ nguyên từ nguồn       │                            
  ├─────────────────────────────────────────────────────────────┼──────────────────────────────────────────────────┤                            
  │ Kiểm tra thiếu field                                        │ ❌ Chưa có — field None được gửi đi bình thường  │                            
  ├─────────────────────────────────────────────────────────────┼──────────────────────────────────────────────────┤                            
  │ Producer là "nhân viên giao hàng" đa nguồn                  │ ❌ Hiện chỉ có Finnhub producer                  │
  └─────────────────────────────────────────────────────────────┴──────────────────────────────────────────────────┘                            
                                                            
  Hai điểm đầu trong bảng chính là phần bạn sẽ cần build thêm khi chuyển sang Giai đoạn 6 của lộ trình (thêm Polygon, Alpaca) và bổ sung lớp    
  validation vào snapshot_to_tick_message().    