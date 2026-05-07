"""Finnhub Equity Search — maps /search endpoint."""

from typing import Any

from dangdatastream.source.core.abstract.fetcher import Fetcher
from dangdatastream.source.core.schema.equity_search import EquitySearchData, EquitySearchQueryParams
from pydantic import Field


class FinnhubEquitySearchQueryParams(EquitySearchQueryParams):
    """Finnhub /search query params."""

    exchange: str | None = Field(
        default=None,
        description="Filter results to a specific exchange (e.g. 'US').",
    )


class FinnhubEquitySearchData(EquitySearchData):
    """One Finnhub search result row."""

    display_symbol: str | None = Field(default=None, description="Display symbol.")
    asset_type: str | None = Field(default=None, description="Security type (e.g. 'Common Stock').")


class FinnhubEquitySearchFetcher(
    Fetcher[FinnhubEquitySearchQueryParams, list[FinnhubEquitySearchData]]
):
    """Fetches symbol search results from Finnhub /search."""

    require_credentials = True

    @staticmethod
    def transform_query(params: dict[str, Any]) -> FinnhubEquitySearchQueryParams:
        return FinnhubEquitySearchQueryParams(**params)

    @staticmethod
    async def aextract_data(
        query: FinnhubEquitySearchQueryParams,
        credentials: dict[str, str] | None,
        **kwargs: Any,
    ) -> list[dict]:
        from ..utils.helpers import finnhub_get

        api_params: dict[str, Any] = {"q": query.query}
        if query.exchange:
            api_params["exchange"] = query.exchange

        raw = await finnhub_get("/search", api_params, credentials)
        results = raw.get("result", []) if isinstance(raw, dict) else []
        return [
            {
                "symbol": r.get("symbol", "").upper(),
                "name": r.get("description"),
                "display_symbol": r.get("displaySymbol"),
                "asset_type": r.get("type"),
            }
            for r in results
            if r.get("symbol")
        ]

    @staticmethod
    def transform_data(
        query: FinnhubEquitySearchQueryParams,
        data: list[dict],
        **kwargs: Any,
    ) -> list[FinnhubEquitySearchData]:
        return [FinnhubEquitySearchData.model_validate(d) for d in data]
