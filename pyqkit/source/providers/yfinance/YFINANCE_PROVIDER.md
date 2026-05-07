# YFinance Provider — Tài liệu Models

> Path: `providers/active/yfinance/openbb_yfinance/models/`  
> Nguồn dữ liệu: Yahoo Finance API (unofficial)  
> Credentials: **Không cần** (hoàn toàn free)  
> Tổng số models: **28 files**

---

## Tổng quan các nhóm chức năng

```
openbb_yfinance/models/
│
├── [PRICE DATA]          equity_historical, equity_quote, index_historical
│                         crypto_historical, currency_historical
│                         futures_historical, futures_curve
│
├── [OPTIONS]             options_chains
│
├── [FUNDAMENTALS]        equity_profile, key_metrics, key_executives
│                         income_statement, balance_sheet, cash_flow
│                         share_statistics, historical_dividends
│                         price_target_consensus
│
├── [SCREENER / SEARCH]   equity_screener, available_indices, etf_info
│
└── [MARKET MOVERS]       active, gainers, losers
                          aggressive_small_caps, growth_tech_equities
                          undervalued_growth_equities, undervalued_large_caps
                          company_news
```

---

## Chi tiết từng file

### NHÓM 1 — PRICE DATA (Dữ liệu giá)

---

#### `equity_historical.py`
**Mục đích**: Lấy lịch sử giá OHLCV của cổ phiếu (stock price bars)

| Thành phần | Chi tiết |
|-----------|---------|
| **QueryParams** | `symbol` (multi OK), `start_date`, `end_date`, `interval`, `extended_hours`, `include_actions`, `adjustment` |
| **Intervals** | `1m`, `2m`, `5m`, `15m`, `30m`, `60m`, `90m`, `1h`, `1d`, `5d`, `1W`, `1M`, `1Q` |
| **Data output** | `date`, `open`, `high`, `low`, `close`, `volume`, `vwap` + `split_ratio`, `dividend` |
| **Giới hạn** | 1m chỉ lấy được 7 ngày gần nhất; 5m = 60 ngày |
| **Adjust** | `splits_only` (default) hoặc `splits_and_dividends` |
| **Multi-symbol** | ✅ Gửi `"AAPL,MSFT,GOOGL"` — lấy nhiều cùng lúc |
| **Delay** | ~15 phút với intraday, EOD không delay |

---

#### `equity_quote.py`
**Mục đích**: Lấy quote real-time (bid/ask, giá hiện tại, MA, volume)

| Thành phần | Chi tiết |
|-----------|---------|
| **QueryParams** | `symbol` (multi OK) |
| **Data output** | `bid`, `ask`, `bid_size`, `ask_size`, `last_price`, `open`, `high`, `low`, `prev_close`, `volume`, `year_high`, `year_low` + `ma_50d`, `ma_200d`, `volume_average`, `volume_average_10d`, `currency` |
| **Method** | `aextract_data` (async) — gọi `Ticker(symbol).get_info()` song song cho nhiều symbols |
| **Delay** | ~15 phút |

---

#### `index_historical.py`
**Mục đích**: Lấy lịch sử giá chỉ số (SP500 ^GSPC, VIX ^VIX, Nasdaq ^IXIC...)

| Thành phần | Chi tiết |
|-----------|---------|
| **QueryParams** | Giống `equity_historical` |
| **Symbols ví dụ** | `^GSPC` (SP500), `^VIX`, `^IXIC` (Nasdaq), `^DJI` |
| **Khác biệt với equity** | Dùng `IndexHistoricalQueryParams` làm base, không có `split_ratio`/`dividend` |

---

#### `crypto_historical.py`
**Mục đích**: Lấy lịch sử giá tiền điện tử

| Thành phần | Chi tiết |
|-----------|---------|
| **Symbols ví dụ** | `BTC-USD`, `ETH-USD` |
| **Intervals** | Như equity_historical |
| **Base** | `CryptoHistoricalQueryParams` + `CryptoHistoricalData` |

---

#### `currency_historical.py`
**Mục đích**: Lấy lịch sử tỷ giá ngoại hối

| Thành phần | Chi tiết |
|-----------|---------|
| **Symbols ví dụ** | `EURUSD=X`, `GBPUSD=X` |
| **Base** | `CurrencyHistoricalQueryParams` + `CurrencyHistoricalData` |

---

#### `futures_historical.py`
**Mục đích**: Lấy lịch sử giá hợp đồng tương lai

| Thành phần | Chi tiết |
|-----------|---------|
| **QueryParams** | `symbol`, `start_date`, `end_date`, `interval` + `expiration` (tháng đáo hạn, e.g. `"2024-06"`) |
| **Symbols ví dụ** | `ES=F` (SP500 futures), `NQ=F`, `CL=F` (crude oil) |
| **Expiration** | Tự động map tháng đáo hạn vào ticker format của Yahoo |

---

#### `futures_curve.py`
**Mục đích**: Lấy toàn bộ đường cong kỳ hạn (futures term structure) của một commodity/index

| Thành phần | Chi tiết |
|-----------|---------|
| **Output** | Giá của từng tháng đáo hạn: tháng 1, 2, 3... → dùng để vẽ contango/backwardation |
| **Symbols ví dụ** | `NG` (natural gas), `CL` (crude oil), `ES` (SP500) |

---

### NHÓM 2 — OPTIONS (Quyền chọn)

---

#### `options_chains.py`
**Mục đích**: Lấy toàn bộ options chain (tất cả strikes × tất cả expiration dates)

| Thành phần | Chi tiết |
|-----------|---------|
| **QueryParams** | `symbol` |
| **Data output** | `contract_symbol`, `expiration`, `strike`, `option_type` (call/put), `bid`, `ask`, `last_trade_price`, `volume`, `open_interest`, `implied_volatility`, `delta`, `gamma`, `theta`, `vega`, `dte` + `in_the_money`, `currency` |
| **Underlying info** | Kèm metadata underlying: `bid/ask`, `last_price`, `open/high/low/close`, `volume`, `year_high/low`, `ma_50/ma_200`, `market_cap`, `dividend_yield` |
| **Return type** | `AnnotatedResult[OptionsChainsData]` — kết quả gồm chains + metadata riêng biệt |
| **Special symbols** | `VIX`, `SPX`, `RUT`, `NDX` tự động prefix `^` |
| **Method** | Async, thread-safe — gọi `t.options` rồi loop qua tất cả expiry dates |
| **Delay** | ~15 phút |

---

### NHÓM 3 — FUNDAMENTALS (Dữ liệu cơ bản)

---

#### `equity_profile.py`
**Mục đích**: Thông tin tổng quan công ty (profile)

| Data output | Chi tiết |
|------------|---------|
| `name`, `exchange`, `issue_type` (EQUITY/ETF/...) | Thông tin nhận dạng |
| `sector`, `industry`, `hq_country`, `hq_address*` | Địa chỉ, ngành |
| `long_description` | Mô tả dài về công ty |
| `employees` | Số nhân viên full-time |
| `market_cap`, `shares_outstanding`, `shares_float` | Cấu trúc vốn |
| `shares_short` | Số cổ phiếu đang bị short |
| `dividend_yield`, `beta` | Cổ tức, rủi ro thị trường |
| `first_stock_price_date` | Ngày IPO |

---

#### `key_metrics.py`
**Mục đích**: Các chỉ số định giá và tài chính quan trọng nhất

| Data output | Chi tiết |
|------------|---------|
| **Định giá** | `pe_ratio` (TTM), `forward_pe`, `peg_ratio`, `price_to_book`, `enterprise_to_revenue`, `enterprise_to_ebitda` |
| **EPS** | `eps_ttm`, `eps_forward` |
| **Tăng trưởng** | `earnings_growth` (YoY), `earnings_growth_quarterly`, `revenue_growth` |
| **Margin** | `gross_margin`, `operating_margin`, `ebitda_margin`, `profit_margin` |
| **Thanh khoản** | `quick_ratio`, `current_ratio`, `debt_to_equity`, `cash_per_share` |
| **Return** | `return_on_assets`, `return_on_equity` |
| **Cổ tức** | `dividend_yield`, `dividend_yield_5y_avg`, `payout_ratio` |
| **ESG Risk** | `overall_risk`, `audit_risk`, `board_risk`, `compensation_risk`, `shareholder_rights_risk` |
| **Khác** | `beta`, `price_return_1y`, `book_value`, `enterprise_value` |

---

#### `income_statement.py`
**Mục đích**: Báo cáo kết quả kinh doanh (P&L)

| Data output | Chi tiết |
|------------|---------|
| `revenue`, `cost_of_revenue`, `gross_profit` | Doanh thu |
| `operating_income`, `ebitda` | Thu nhập hoạt động |
| `net_income`, `total_pre_tax_income` | Thu nhập ròng |
| `basic_eps`, `diluted_eps` | EPS |
| `selling_general_and_admin_expense`, `research_and_development_expense` | Chi phí |
| **Periods** | `annual` (default, tối đa 5 kỳ) hoặc `quarter` |

---

#### `balance_sheet.py`
**Mục đích**: Bảng cân đối kế toán

| Data output | Chi tiết |
|------------|---------|
| Assets | `cash`, `short_term_investments`, `net_receivables`, `total_current_assets`, `plant_property_equipment_net` |
| Liabilities | `current_liabilities`, `long_term_debt`, `total_liabilities` |
| Equity | `total_common_equity`, `retained_earnings` |
| **Periods** | `annual` / `quarter`, tối đa 5 kỳ |

---

#### `cash_flow.py`
**Mục đích**: Báo cáo lưu chuyển tiền tệ

| Data output | Chi tiết |
|------------|---------|
| `operating_cash_flow` | Tiền từ hoạt động kinh doanh |
| `capital_expenditures` | Đầu tư tài sản cố định (CapEx) |
| `free_cash_flow` | Free cash flow = operating - capex |
| `investing_activities`, `financing_activities` | Các luồng khác |
| **Periods** | `annual` / `quarter`, tối đa 5 kỳ |

---

#### `share_statistics.py`
**Mục đích**: Thống kê cổ phiếu chi tiết (short interest, float...)

| Data output | Chi tiết |
|------------|---------|
| `shares_outstanding`, `shares_float` | Tổng cổ phiếu lưu hành/float |
| `shares_short`, `short_ratio`, `short_percent_of_float` | Short interest |
| `implied_shares_outstanding` | Cổ phiếu tính cả convertible |
| `days_to_cover` | Số ngày để cover short |

---

#### `historical_dividends.py`
**Mục đích**: Lịch sử chi trả cổ tức (đã điều chỉnh split)

| Data output | Chi tiết |
|------------|---------|
| `ex_dividend_date` | Ngày ex-dividend |
| `amount` | Giá trị cổ tức mỗi cổ phiếu (split-adjusted) |

---

#### `price_target_consensus.py`
**Mục đích**: Tổng hợp price target của các analyst

| Data output | Chi tiết |
|------------|---------|
| `target_high`, `target_low`, `target_mean`, `target_median` | Phân phối price target |
| `recommendation` | Buy/Hold/Sell rating |
| `recommendation_mean` | Điểm trung bình (1=Strong Buy, 5=Strong Sell) |
| `number_of_analysts` | Số analyst đưa ra target |

---

#### `key_executives.py`
**Mục đích**: Danh sách ban lãnh đạo công ty

| Data output | Chi tiết |
|------------|---------|
| `name`, `title` | Tên và chức danh |
| `total_pay` | Tổng thu nhập năm |
| `year_born` | Năm sinh |

---

### NHÓM 4 — SCREENER / SEARCH

---

#### `equity_screener.py`
**Mục đích**: Lọc cổ phiếu theo nhiều tiêu chí (custom screener)

| Thành phần | Chi tiết |
|-----------|---------|
| **Filters** | `country` (ISO), `exchange`, `sector`, `industry`, `mktcap_min/max`, `price_min/max`, `volume_min/max`, `beta_min/max` |
| **Default** | US stocks, mktcap > $500M, price > $5, volume > 10K |
| **Limit** | Tối đa 200 results (default), set `0` để lấy tất cả |
| **Engine** | Gọi Yahoo Finance internal screener API với JSON payload |
| **Output** | Giá, volume, mktcap, P/E, 52w high/low, % change hôm nay... |

---

#### `available_indices.py`
**Mục đích**: Danh sách tất cả chỉ số thị trường có trong Yahoo Finance

| Data output | `name`, `symbol` (dạng `^GSPC`, `^VIX`...) |

---

#### `etf_info.py`
**Mục đích**: Thông tin chi tiết về một ETF

| Data output | Chi tiết |
|------------|---------|
| `name`, `symbol`, `exchange` | Nhận dạng |
| `asset_class`, `category`, `family` | Phân loại ETF |
| `expense_ratio` | Phí quản lý |
| `aum` | Assets under management |
| `nav`, `nav_date` | Net asset value |
| `holdings_top10` | 10 cổ phiếu lớn nhất |

---

### NHÓM 5 — MARKET MOVERS (Biến động thị trường)

Tất cả các file trong nhóm này đều dùng Yahoo Finance **predefined screeners** — trả về danh sách cổ phiếu theo tiêu chí đặt sẵn.

| File | Screener source | Mô tả |
|------|----------------|-------|
| `active.py` | `predefined/most_actives` | Cổ phiếu khối lượng giao dịch cao nhất hôm nay |
| `gainers.py` | `predefined/day_gainers` | Cổ phiếu tăng nhiều nhất hôm nay (% change) |
| `losers.py` | `predefined/day_losers` | Cổ phiếu giảm nhiều nhất hôm nay (% change) |
| `aggressive_small_caps.py` | `predefined/aggressive_small_caps` | Small caps tăng trưởng mạnh |
| `growth_tech_equities.py` | `predefined/growth_technology_stocks` | Tech stocks tăng trưởng |
| `undervalued_growth_equities.py` | `predefined/undervalued_growth_stocks` | Growth stocks định giá thấp |
| `undervalued_large_caps.py` | `predefined/undervalued_large_caps` | Large caps định giá thấp |

**Data output chung cho tất cả market movers** (từ `YFPredefinedScreenerData`):
- `symbol`, `name`, `exchange`, `sector`, `industry`
- `price`, `change`, `change_percent`, `volume`
- `market_cap`, `pe_ratio`, `52w_high`, `52w_low`
- `avg_volume_3m`, `eps_ttm`, `revenue_ttm`

---

#### `company_news.py`
**Mục đích**: Tin tức liên quan đến công ty

| Thành phần | Chi tiết |
|-----------|---------|
| **QueryParams** | `symbol` (bắt buộc), `limit` |
| **Data output** | `date`, `title`, `url`, `text` (tóm tắt), `source`, `images` |
| **Source** | `https://finance.yahoo.com/news/` |

---

## Bảng tóm tắt toàn bộ — tra cứu nhanh

| File | Fetcher class | Input key params | Output chính | Async? |
|------|--------------|-----------------|-------------|--------|
| `equity_historical` | `YFinanceEquityHistoricalFetcher` | symbol, start/end, interval | OHLCV bars | ❌ sync |
| `equity_quote` | `YFinanceEquityQuoteFetcher` | symbol | bid/ask, price, MA | ✅ async |
| `options_chains` | `YFinanceOptionsChainsFetcher` | symbol | full chain calls+puts | ✅ async |
| `equity_profile` | `YFinanceEquityProfileFetcher` | symbol | company info | ✅ async |
| `key_metrics` | `YFinanceKeyMetricsFetcher` | symbol | PE, EPS, margins, risk | ✅ async |
| `income_statement` | `YFinanceIncomeStatementFetcher` | symbol, period, limit | P&L kỳ kế toán | ✅ async |
| `balance_sheet` | `YFinanceBalanceSheetFetcher` | symbol, period, limit | Bảng CĐKT | ✅ async |
| `cash_flow` | `YFinanceCashFlowStatementFetcher` | symbol, period, limit | Lưu chuyển tiền tệ | ✅ async |
| `share_statistics` | `YFinanceShareStatisticsFetcher` | symbol | Short interest, float | ✅ async |
| `historical_dividends` | `YFinanceHistoricalDividendsFetcher` | symbol | Lịch sử cổ tức | ✅ async |
| `price_target_consensus` | `YFinancePriceTargetConsensusFetcher` | symbol | Analyst targets | ✅ async |
| `key_executives` | `YFinanceKeyExecutivesFetcher` | symbol | Ban lãnh đạo | ✅ async |
| `equity_screener` | `YFinanceEquityScreenerFetcher` | country, sector, mktcap... | Danh sách cổ phiếu lọc | ✅ async |
| `available_indices` | `YFinanceAvailableIndicesFetcher` | — | Danh sách chỉ số | ✅ async |
| `etf_info` | `YFinanceEtfInfoFetcher` | symbol | ETF metadata | ✅ async |
| `index_historical` | `YFinanceIndexHistoricalFetcher` | symbol, interval | OHLCV chỉ số | ❌ sync |
| `crypto_historical` | `YFinanceCryptoHistoricalFetcher` | symbol (BTC-USD) | OHLCV crypto | ❌ sync |
| `currency_historical` | `YFinanceCurrencyHistoricalFetcher` | symbol (EURUSD=X) | OHLCV forex | ❌ sync |
| `futures_historical` | `YFinanceFuturesHistoricalFetcher` | symbol, expiration | OHLCV futures | ❌ sync |
| `futures_curve` | `YFinanceFuturesCurveFetcher` | symbol | Term structure | ✅ async |
| `company_news` | `YFinanceCompanyNewsFetcher` | symbol, limit | Tin tức | ✅ async |
| `active` | `YFActiveFetcher` | limit | Most active stocks | ✅ async |
| `gainers` | `YFGainersFetcher` | limit | Top gainers hôm nay | ✅ async |
| `losers` | `YFLosersFetcher` | limit | Top losers hôm nay | ✅ async |
| `aggressive_small_caps` | `YFAggressiveSmallCapsFetcher` | limit | Small caps tăng mạnh | ✅ async |
| `growth_tech_equities` | `YFGrowthTechEquitiesFetcher` | limit | Tech growth stocks | ✅ async |
| `undervalued_growth_equities` | `YFUndervaluedGrowthEquitiesFetcher` | limit | Undervalued growth | ✅ async |
| `undervalued_large_caps` | `YFUndervaluedLargeCapsFetcher` | limit | Undervalued large caps | ✅ async |

---

## Ghi chú kỹ thuật quan trọng

### Cách gọi multi-symbol
Tất cả fetcher có `multiple_items_allowed: True` đều nhận chuỗi phân cách bởi dấu phẩy:
```python
params = {"symbol": "AAPL,MSFT,GOOGL"}
```
Bên trong code, các symbol được tách và gọi **song song** qua `asyncio.gather()`.

### Giới hạn lịch sử intraday
| Interval | Giới hạn lịch sử |
|----------|-----------------|
| 1m | 7 ngày |
| 2m, 5m | 60 ngày |
| 15m, 30m, 60m, 90m | 60 ngày |
| 1h | 730 ngày (2 năm) |
| 1d trở lên | Không giới hạn |

### Các file dùng `extract_data` (sync) thay vì `aextract_data`
`equity_historical`, `index_historical`, `crypto_historical`, `currency_historical`, `futures_historical` — vì chúng dùng `yf.download()` là sync call của thư viện yfinance, được wrap bằng `asyncio.to_thread()` ở tầng trên.

### `AnnotatedResult` trong options_chains
`options_chains` trả `AnnotatedResult[OptionsChainsData]` thay vì `list[...]` — tức là kết quả gồm 2 phần:
- `.result` → chains data (tất cả contracts)
- `.metadata` → underlying stock info (giá, volume, market cap...)
