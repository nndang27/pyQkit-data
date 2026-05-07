"""Finnhub Equity Profile — maps /stock/profile2 endpoint."""

from datetime import date as dateType
from typing import Any

from dangdatastream.source.core.abstract.fetcher import Fetcher
from dangdatastream.source.core.schema.equity_info import EquityInfoData, EquityInfoQueryParams
from pydantic import Field


class FinnhubEquityProfileQueryParams(EquityInfoQueryParams):
    """Finnhub /stock/profile2 query params."""

    __json_schema_extra__ = {"symbol": {"multiple_items_allowed": True}}


class FinnhubEquityProfileData(EquityInfoData):
    """Finnhub company profile data.

    Extends EquityInfoData with Finnhub-specific fields.
    """

    __alias_dict__ = {
        "name": "name",
        "stock_exchange": "exchange",
        "company_url": "weburl",
        "business_phone_no": "phone",
        "hq_country": "country",
        "industry_category": "finnhubIndustry",
    }

    logo: str | None = Field(default=None, description="Company logo URL.")
    market_cap: float | None = Field(
        default=None, description="Market capitalisation in USD millions."
    )
    shares_outstanding: float | None = Field(
        default=None, description="Shares outstanding in millions."
    )
    ipo_date: dateType | None = Field(default=None, description="IPO date.")
    currency: str | None = Field(default=None, description="Reporting currency.")


class FinnhubEquityProfileFetcher(
    Fetcher[FinnhubEquityProfileQueryParams, list[FinnhubEquityProfileData]]
):
    """Fetches company profiles from Finnhub /stock/profile2."""

    require_credentials = True

    @staticmethod
    def transform_query(params: dict[str, Any]) -> FinnhubEquityProfileQueryParams:
        return FinnhubEquityProfileQueryParams(**params)

    @staticmethod
    async def aextract_data(
        query: FinnhubEquityProfileQueryParams,
        credentials: dict[str, str] | None,
        **kwargs: Any,
    ) -> list[dict]:
        import asyncio
        from ..utils.helpers import finnhub_get

        symbols = [s.strip().upper() for s in query.symbol.split(",") if s.strip()]

        async def fetch_one(symbol: str) -> dict | None:
            try:
                raw = await finnhub_get("/stock/profile2", {"symbol": symbol}, credentials)
                if not raw or not raw.get("name"):
                    return None
                return {
                    "symbol": symbol,
                    "name": raw.get("name"),
                    "exchange": raw.get("exchange"),
                    "weburl": raw.get("weburl"),
                    "phone": raw.get("phone"),
                    "country": raw.get("country"),
                    "finnhubIndustry": raw.get("finnhubIndustry"),
                    "logo": raw.get("logo"),
                    "market_cap": raw.get("marketCapitalization"),
                    "shares_outstanding": raw.get("shareOutstanding"),
                    "ipo_date": raw.get("ipo") or None,
                    "currency": raw.get("currency"),
                }
            except Exception as exc:  # noqa: BLE001
                import warnings
                warnings.warn(f"Finnhub profile error for {symbol}: {exc}")
                return None

        results = await asyncio.gather(*(fetch_one(s) for s in symbols))
        return [r for r in results if r is not None]

    @staticmethod
    def transform_data(
        query: FinnhubEquityProfileQueryParams,
        data: list[dict],
        **kwargs: Any,
    ) -> list[FinnhubEquityProfileData]:
        return [FinnhubEquityProfileData.model_validate(d) for d in data]
