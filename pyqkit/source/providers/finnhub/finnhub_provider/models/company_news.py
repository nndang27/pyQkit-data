"""Finnhub Company News — maps /company-news and /news endpoints."""

from datetime import datetime, timezone
from typing import Any

from dangdatastream.source.core.abstract.fetcher import Fetcher
from dangdatastream.source.core.schema.company_news import CompanyNewsData, CompanyNewsQueryParams
from pydantic import Field


class FinnhubCompanyNewsQueryParams(CompanyNewsQueryParams):
    """Finnhub /company-news (symbol required) or /news (category, no symbol) query."""

    category: str = Field(
        default="general",
        description=(
            "Market news category when symbol is not provided: "
            "'general', 'forex', 'crypto', 'merger'."
        ),
    )


class FinnhubCompanyNewsData(CompanyNewsData):
    """Finnhub news article."""

    __alias_dict__ = {
        "date": "datetime",
        "title": "headline",
        "excerpt": "summary",
        "url": "url",
    }

    source: str | None = Field(default=None, description="News source name.")
    image: str | None = Field(default=None, description="Article thumbnail URL.")
    category: str | None = Field(default=None, description="News category.")
    related: str | None = Field(default=None, description="Related ticker symbols.")


class FinnhubCompanyNewsFetcher(
    Fetcher[FinnhubCompanyNewsQueryParams, list[FinnhubCompanyNewsData]]
):
    """Fetches company or market news from Finnhub."""

    require_credentials = True

    @staticmethod
    def transform_query(params: dict[str, Any]) -> FinnhubCompanyNewsQueryParams:
        return FinnhubCompanyNewsQueryParams(**params)

    @staticmethod
    async def aextract_data(
        query: FinnhubCompanyNewsQueryParams,
        credentials: dict[str, str] | None,
        **kwargs: Any,
    ) -> list[dict]:
        from datetime import date
        from ..utils.helpers import finnhub_get

        limit = query.limit or 20

        if query.symbol:
            end = query.end_date or date.today()
            start = query.start_date or date(end.year, end.month, max(1, end.day - 7))
            raw = await finnhub_get(
                "/company-news",
                {
                    "symbol": query.symbol,
                    "from": start.isoformat(),
                    "to": end.isoformat(),
                },
                credentials,
            )
        else:
            raw = await finnhub_get(
                "/news",
                {"category": query.category},
                credentials,
            )

        articles = raw if isinstance(raw, list) else []
        seen: set[int] = set()
        results = []
        for art in articles:
            art_id = art.get("id", 0)
            if art_id in seen:
                continue
            seen.add(art_id)
            ts = art.get("datetime", 0)
            results.append({
                "datetime": datetime.fromtimestamp(ts, tz=timezone.utc) if ts else None,
                "headline": art.get("headline", ""),
                "summary": art.get("summary"),
                "url": art.get("url", ""),
                "source": art.get("source"),
                "image": art.get("image"),
                "category": art.get("category"),
                "related": art.get("related"),
                "symbols": art.get("related"),
            })
            if len(results) >= limit:
                break
        return results

    @staticmethod
    def transform_data(
        query: FinnhubCompanyNewsQueryParams,
        data: list[dict],
        **kwargs: Any,
    ) -> list[FinnhubCompanyNewsData]:
        return [FinnhubCompanyNewsData.model_validate(d) for d in data]
