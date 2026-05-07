 VWAP là gì mà phải tách riêng file vwap_calculator.py ra với các indicators indicator_engine.py        RSI, MACD, Bollinger Bands, EMA, SMA realtime    
                                                                                                                                                       
  Read 1 file (ctrl+o to expand)                                                                                                                          
                                                                                                                                                          
⏺ Câu hỏi rất đúng chỗ. Lý do tách file không phải vì VWAP "quan trọng hơn" mà vì VWAP thuộc một loại tính toán hoàn toàn khác về mặt kỹ thuật.
                                                                                                                                                          
  ---                                                                                     
  RSI, MACD, EMA, SMA, Bollinger — dùng giá đóng cửa của bar                                                                                              
                                                                                                                                                          
  Toàn bộ các chỉ báo kỹ thuật truyền thống này chỉ cần một mảng giá close của N bar gần nhất. Không cần biết volume. Không cần biết có bao nhiêu tick    
  trong mỗi bar. Chỉ cần chuỗi [185.10, 185.22, 184.90, 185.40, ...].                                                                                     
                  
  EMA(20) của AAPL = trung bình có trọng số của 20 giá close gần nhất                                                                                     
  RSI(14) của AAPL = công thức trên 14 giá close gần nhất                                                                                                 
  MACD    của AAPL = EMA(12) - EMA(26)                                                                                                                    
  Bollinger(20)    = SMA(20) ± 2 × độ lệch chuẩn của 20 close gần nhất                                                                                    
                                                                                                                                                          
  Đặc điểm chung:                                                                                                                                         
  - Input: bar đã đóng (close price)                                                                                                                      
  - Không reset theo ngày                                                                                                                                 
  - Tính lại bất cứ lúc nào từ dữ liệu lịch sử được
  - Chạy trên bars.* topic — chờ bar đóng mới tính                                                                                                        
                                                                                                                                                          
  ---                                                                                                                                                     
  VWAP — hoàn toàn khác                                                                                                                                   
                                                                                                                                                          
  VWAP = Volume Weighted Average Price = Σ(price × volume) / Σ(volume)
                                                                                                                                                          
  Nhưng vấn đề là "Σ tính từ khi nào đến khi nào?"                                                                                                        
                                                                                                                                                          
  Câu trả lời: từ 9:30 sáng đến hiện tại, reset mỗi ngày.                                                                                                 
                  
  9:30:00 — tick: $185.10, vol 500    → VWAP = 185.10                                                                                                     
  9:30:01 — tick: $185.22, vol 200    → VWAP = (185.10×500 + 185.22×200) / 700 = 185.13                                                                   
  9:30:02 — tick: $184.90, vol 1000   → VWAP = (tử số cũ + 184.90×1000) / (700+1000) = 184.99                                                             
  ...                                                                                                                                                     
  14:23:05 — tick: $191.00, vol 300   → VWAP = 187.42  ← tích lũy từ đầu ngày đến đây                                                                     
  ...                                                                                                                                                     
  16:00:00 — đóng cửa                 → VWAP ngày = 188.10 (cố định)
  9:30:00 ngày hôm sau                → VWAP reset về 0, bắt đầu tích lũy lại                                                                             
                                                                                                                                                          
  Đây không phải "tính trên N bar gần nhất" — đây là tích lũy liên tục từ đầu phiên giao dịch, reset mỗi sáng.                                            
                                                                                                                                                          
  ---                                                                                                                                                     
  Tại sao khác nhau về mặt kỹ thuật
                                                                                                                                                          
  ┌────────────────────────┬─────────────────────────────┬───────────────────────────────────────┐
  │        Tiêu chí        │      RSI / EMA / MACD       │                 VWAP                  │                                                        
  ├────────────────────────┼─────────────────────────────┼───────────────────────────────────────┤                                                        
  │ Input                  │ Close price của bar đã đóng │ Tick (price + volume) từng giao dịch  │                                                        
  ├────────────────────────┼─────────────────────────────┼───────────────────────────────────────┤                                                        
  │ Window                 │ N bar gần nhất (cố định)    │ Toàn bộ phiên hôm nay (session-based) │                                                        
  ├────────────────────────┼─────────────────────────────┼───────────────────────────────────────┤                                                        
  │ Reset                  │ Không reset                 │ Reset mỗi ngày lúc 9:30 AM            │                                                        
  ├────────────────────────┼─────────────────────────────┼───────────────────────────────────────┤                                                        
  │ Tính lại từ lịch sử?   │ Được, từ mảng close[]       │ Không chính xác — cần tick gốc        │
  ├────────────────────────┼─────────────────────────────┼───────────────────────────────────────┤                                                        
  │ Đọc từ Kafka topic nào │ bars.1m.* (bar đã đóng)     │ ticks.equities.* (tick realtime)      │
  ├────────────────────────┼─────────────────────────────┼───────────────────────────────────────┤                                                        
  │ State                  │ Sliding window N phần tử    │ Hai biến tích lũy: Σ(P×V) và Σ(V)     │
  └────────────────────────┴─────────────────────────────┴───────────────────────────────────────┘                                                        
                  
  Nhìn vào bar_aggregator.py của bạn, field vwap trong Bar là VWAP của riêng từng bar (VWAP trong 1 phút). Đó không phải VWAP mà trader dùng.             
                  
  ---                                                                                                                                                     
  Hai loại VWAP trong thực tế
                                                                                                                                                          
  1. Bar VWAP — đã có trong bar_aggregator.py
                                                                                                                                                          
  # _OpenBar trong bar_aggregator.py:
  vwap_num += price * volume   # tích lũy trong 1 phút                                                                                                    
  vwap_den += volume                                                                                                                                      
  vwap = vwap_num / vwap_den   # khi bar đóng → VWAP của 1 phút đó                                                                                        
  → Trả lời: "giá trung bình theo volume TRONG 1 phút này là bao nhiêu?"                                                                                  
                                                                                                                                                          
  2. Session VWAP — cần vwap_calculator.py                                                                                                                
                                                                                                                                                          
  # Session state, reset mỗi ngày:
  class SessionVWAP:                                                                                                                                      
      session_num: float = 0.0   # Σ(price × volume) từ 9:30 AM                                                                                           
      session_den: float = 0.0   # Σ(volume) từ 9:30 AM                                                                                                   
                                                                                                                                                          
      def on_tick(self, price, volume, ts):                                                                                                               
          if is_new_session(ts):   # phát hiện ngày mới
              self.reset()                                                                                                                                
          self.session_num += price * volume                                                                                                              
          self.session_den += volume                                                                                                                      
          return self.session_num / self.session_den  # VWAP hiện tại                                                                                     
  → Trả lời: "giá trung bình theo volume từ đầu ngày đến BÂY GIỜ là bao nhiêu?"                                                                           
                                                                                                                                                          
  ---                                                                                                                                                     
  VWAP dùng để làm gì mà trader quan tâm                                                                                                                  
  # _OpenBar trong bar_aggregator.py:
  vwap_num += price * volume   # tích lũy trong 1 phút
  vwap_den += volume
  vwap = vwap_num / vwap_den   # khi bar đóng → VWAP của 1 phút đó
  → Trả lời: "giá trung bình theo volume TRONG 1 phút này là bao nhiêu?"

  2. Session VWAP — cần vwap_calculator.py

  # Session state, reset mỗi ngày:
  class SessionVWAP:
      session_num: float = 0.0   # Σ(price × volume) từ 9:30 AM
      session_den: float = 0.0   # Σ(volume) từ 9:30 AM

      def on_tick(self, price, volume, ts):
          if is_new_session(ts):   # phát hiện ngày mới
              self.reset()
          self.session_num += price * volume
          self.session_den += volume
          return self.session_num / self.session_den  # VWAP hiện tại
  → Trả lời: "giá trung bình theo volume từ đầu ngày đến BÂY GIỜ là bao nhiêu?"

  ---
  VWAP dùng để làm gì mà trader quan tâm

  Đây là benchmark của institutional trader (quỹ lớn, market maker):

  Bạn mua 10,000 cổ AAPL trong ngày, trung bình $185.20
  VWAP cuối ngày = $188.10

  → Bạn mua dưới VWAP → tốt, bạn mua rẻ hơn thị trường
  → Nếu bạn mua trên VWAP → bạn mua đắt hơn phần còn lại của thị trường

  Giá cổ phiếu nằm trên VWAP = thị trường đang mạnh (người mua kiểm soát). Nằm dưới VWAP = thị trường đang yếu. Nhiều thuật toán trading dùng VWAP làm
  signal: giá vừa vượt lên trên VWAP → mua.

  ---
  Tóm lại tại sao tách file

  - indicator_engine.py — đọc từ bars.*, tính trên close[], không biết đến tick, không biết ngày mới
  - vwap_calculator.py — đọc trực tiếp từ ticks.equities.*, giữ state tích lũy theo ngày, logic reset phiên, có thể mở rộng thành Anchored VWAP (AVWAP —
  reset từ một sự kiện bất kỳ như earnings)

  Hai file này khác nhau ở input, state model, và cách đọc từ Kafka — không thể gộp vào một class chung mà không làm nó trở nên rối.
