"""Finnhub Equity Quote — maps /quote endpoint."""

from datetime import datetime, timezone
from typing import Any

from dangdatastream.source.core.abstract.fetcher import Fetcher
from dangdatastream.source.core.schema.equity_quote import EquityQuoteData, EquityQuoteQueryParams
from pydantic import Field


class FinnhubEquityQuoteQueryParams(EquityQuoteQueryParams):
    """Finnhub /quote query — one symbol per call."""

    __json_schema_extra__ = {"symbol": {"multiple_items_allowed": True}}


class FinnhubEquityQuoteData(EquityQuoteData):
    """Finnhub quote snapshot.

    Finnhub /quote fields:
      c  → last_price (current price)
      d  → change
      dp → change_percent
      h  → high
      l  → low
      o  → open
      pc → prev_close
      t  → last_timestamp (Unix seconds UTC)
    """

    __alias_dict__ = {
        "last_price": "c",
        "change": "d",
        "change_percent": "dp",
        "high": "h",
        "low": "l",
        "open": "o",
        "prev_close": "pc",
    }

    market_cap: float | None = Field(default=None, description="Market capitalisation (USD millions).")
    currency: str | None = Field(default=None, description="Trading currency.")
    logo: str | None = Field(default=None, description="Company logo URL.")
    industry: str | None = Field(default=None, description="Finnhub industry classification.")


class FinnhubEquityQuoteFetcher(
    Fetcher[FinnhubEquityQuoteQueryParams, list[FinnhubEquityQuoteData]]
):
    """Fetches real-time quote snapshots from Finnhub /quote."""

    require_credentials = True

    @staticmethod
    def transform_query(params: dict[str, Any]) -> FinnhubEquityQuoteQueryParams:
        return FinnhubEquityQuoteQueryParams(**params)

    @staticmethod
    async def aextract_data(
        query: FinnhubEquityQuoteQueryParams,
        credentials: dict[str, str] | None,
        **kwargs: Any,
    ) -> list[dict]:
        import asyncio
        from ..utils.helpers import finnhub_get

        symbols = [s.strip().upper() for s in query.symbol.split(",") if s.strip()]

        async def fetch_one(symbol: str) -> dict | None:
            try:
                data = await finnhub_get("/quote", {"symbol": symbol}, credentials)
                if not data or data.get("c", 0) == 0:
                    return None
                ts = data.get("t")
                result: dict = {
                    "symbol": symbol,
                    "c": data.get("c"),
                    "d": data.get("d"),
                    "dp": data.get("dp"),
                    "h": data.get("h"),
                    "l": data.get("l"),
                    "o": data.get("o"),
                    "pc": data.get("pc"),
                    "last_timestamp": (
                        datetime.fromtimestamp(ts, tz=timezone.utc) if ts else None
                    ),
                }
                return result
            except Exception as exc:  # noqa: BLE001
                import warnings
                warnings.warn(f"Finnhub quote error for {symbol}: {exc}")
                return None

        results = await asyncio.gather(*(fetch_one(s) for s in symbols))
        return [r for r in results if r is not None]

    @staticmethod
    def transform_data(
        query: FinnhubEquityQuoteQueryParams,
        data: list[dict],
        **kwargs: Any,
    ) -> list[FinnhubEquityQuoteData]:
        return [FinnhubEquityQuoteData.model_validate(d) for d in data]
