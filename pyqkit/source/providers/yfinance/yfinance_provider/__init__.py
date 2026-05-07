"""Yahoo Finance provider module."""

from dangdatastream.source.core.abstract.provider import Provider
from .models.active import YFActiveFetcher
from .models.aggressive_small_caps import YFAggressiveSmallCapsFetcher
from .models.available_indices import YFinanceAvailableIndicesFetcher
from .models.balance_sheet import YFinanceBalanceSheetFetcher
from .models.cash_flow import YFinanceCashFlowStatementFetcher
from .models.company_news import YFinanceCompanyNewsFetcher
from .models.crypto_historical import YFinanceCryptoHistoricalFetcher
from .models.currency_historical import YFinanceCurrencyHistoricalFetcher
from .models.equity_historical import YFinanceEquityHistoricalFetcher
from .models.equity_profile import YFinanceEquityProfileFetcher
from .models.equity_quote import YFinanceEquityQuoteFetcher
from .models.equity_screener import YFinanceEquityScreenerFetcher
from .models.etf_info import YFinanceEtfInfoFetcher
from .models.futures_curve import YFinanceFuturesCurveFetcher
from .models.futures_historical import YFinanceFuturesHistoricalFetcher
from .models.gainers import YFGainersFetcher
from .models.growth_tech_equities import YFGrowthTechEquitiesFetcher
from .models.historical_dividends import (
    YFinanceHistoricalDividendsFetcher,
)
from .models.income_statement import YFinanceIncomeStatementFetcher
from .models.index_historical import (
    YFinanceIndexHistoricalFetcher,
)
from .models.key_executives import YFinanceKeyExecutivesFetcher
from .models.key_metrics import YFinanceKeyMetricsFetcher
from .models.losers import YFLosersFetcher
from .models.options_chains import YFinanceOptionsChainsFetcher
from .models.price_target_consensus import (
    YFinancePriceTargetConsensusFetcher,
)
from .models.share_statistics import YFinanceShareStatisticsFetcher
from .models.undervalued_growth_equities import (
    YFUndervaluedGrowthEquitiesFetcher,
)
from .models.undervalued_large_caps import YFUndervaluedLargeCapsFetcher

provider = Provider(
    name="yfinance",
    website="https://finance.yahoo.com",
    description="""Yahoo! Finance is a web-based platform that offers financial news,
data, and tools for investors and individuals interested in tracking and analyzing
financial markets and assets.""",
    fetcher_dict={
        "AvailableIndices": YFinanceAvailableIndicesFetcher,
        "BalanceSheet": YFinanceBalanceSheetFetcher,
        "CashFlowStatement": YFinanceCashFlowStatementFetcher,
        "CompanyNews": YFinanceCompanyNewsFetcher,
        "CryptoHistorical": YFinanceCryptoHistoricalFetcher,
        "CurrencyHistorical": YFinanceCurrencyHistoricalFetcher,
        "EquityActive": YFActiveFetcher,
        "EquityAggressiveSmallCaps": YFAggressiveSmallCapsFetcher,
        "EquityGainers": YFGainersFetcher,
        "EquityHistorical": YFinanceEquityHistoricalFetcher,
        "EquityInfo": YFinanceEquityProfileFetcher,
        "EquityLosers": YFLosersFetcher,
        "EquityQuote": YFinanceEquityQuoteFetcher,
        "EquityScreener": YFinanceEquityScreenerFetcher,
        "EquityUndervaluedGrowth": YFUndervaluedGrowthEquitiesFetcher,
        "EquityUndervaluedLargeCaps": YFUndervaluedLargeCapsFetcher,
        "EtfHistorical": YFinanceEquityHistoricalFetcher,
        "EtfInfo": YFinanceEtfInfoFetcher,
        "FuturesCurve": YFinanceFuturesCurveFetcher,
        "FuturesHistorical": YFinanceFuturesHistoricalFetcher,
        "GrowthTechEquities": YFGrowthTechEquitiesFetcher,
        "HistoricalDividends": YFinanceHistoricalDividendsFetcher,
        "IncomeStatement": YFinanceIncomeStatementFetcher,
        "IndexHistorical": YFinanceIndexHistoricalFetcher,
        "KeyExecutives": YFinanceKeyExecutivesFetcher,
        "KeyMetrics": YFinanceKeyMetricsFetcher,
        "OptionsChains": YFinanceOptionsChainsFetcher,
        "PriceTargetConsensus": YFinancePriceTargetConsensusFetcher,
        "ShareStatistics": YFinanceShareStatisticsFetcher,
    },
    repr_name="Yahoo Finance",
)
