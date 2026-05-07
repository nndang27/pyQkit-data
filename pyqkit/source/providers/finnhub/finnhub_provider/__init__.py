"""Finnhub provider module."""

from dangdatastream.source.core.abstract.provider import Provider
from .models.company_news import FinnhubCompanyNewsFetcher
from .models.equity_historical import FinnhubEquityHistoricalFetcher
from .models.equity_profile import FinnhubEquityProfileFetcher
from .models.equity_quote import FinnhubEquityQuoteFetcher
from .models.equity_search import FinnhubEquitySearchFetcher

provider = Provider(
    name="finnhub",
    repr_name="Finnhub",
    website="https://finnhub.io",
    description=(
        "Finnhub provides real-time RESTful APIs and WebSocket for stocks, "
        "forex, and crypto. Free tier: 60 req/min, US stocks real-time, "
        "WebSocket up to 50 symbols."
    ),
    credentials=["api_key"],
    instructions=(
        "Register at https://finnhub.io/register (no credit card required). "
        "Copy your API key from the dashboard and set it as the "
        "FINNHUB_API_KEY environment variable."
    ),
    fetcher_dict={
        "EquityQuote": FinnhubEquityQuoteFetcher,
        "EquityHistorical": FinnhubEquityHistoricalFetcher,
        "EquityInfo": FinnhubEquityProfileFetcher,
        "EquitySearch": FinnhubEquitySearchFetcher,
        "CompanyNews": FinnhubCompanyNewsFetcher,
    },
)
