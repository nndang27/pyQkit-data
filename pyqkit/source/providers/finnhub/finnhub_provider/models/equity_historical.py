"""Finnhub Equity Historical — maps /stock/candle endpoint."""

from datetime import datetime, timezone
from typing import Any, Literal

from dangdatastream.source.core.abstract.fetcher import Fetcher
from dangdatastream.source.core.schema.equity_historical import EquityHistoricalData, EquityHistoricalQueryParams
from dangdatastream.source.core.utils.errors import EmptyDataError
from pydantic import Field


_Resolution = Literal["1", "5", "15", "30", "60", "D", "W", "M"]


class FinnhubEquityHistoricalQueryParams(EquityHistoricalQueryParams):
    """Finnhub /stock/candle query params."""

    resolution: _Resolution = Field(
        default="D",
        description=(
            "Bar resolution: '1','5','15','30','60' (minutes), "
            "'D' (daily), 'W' (weekly), 'M' (monthly)."
        ),
    )


class FinnhubEquityHistoricalData(EquityHistoricalData):
    """Finnhub OHLCV bar."""


class FinnhubEquityHistoricalFetcher(
    Fetcher[FinnhubEquityHistoricalQueryParams, list[FinnhubEquityHistoricalData]]
):
    """Fetches historical OHLCV bars from Finnhub /stock/candle."""

    require_credentials = True

    @staticmethod
    def transform_query(params: dict[str, Any]) -> FinnhubEquityHistoricalQueryParams:
        return FinnhubEquityHistoricalQueryParams(**params)

    @staticmethod
    async def aextract_data(
        query: FinnhubEquityHistoricalQueryParams,
        credentials: dict[str, str] | None,
        **kwargs: Any,
    ) -> list[dict]:
        from datetime import date
        from ..utils.helpers import finnhub_get

        end = query.end_date or date.today()
        start = query.start_date or date(end.year - 1, end.month, end.day)

        from_ts = int(datetime(start.year, start.month, start.day, tzinfo=timezone.utc).timestamp())
        to_ts = int(datetime(end.year, end.month, end.day, 23, 59, 59, tzinfo=timezone.utc).timestamp())

        raw = await finnhub_get(
            "/stock/candle",
            {
                "symbol": query.symbol,
                "resolution": query.resolution,
                "from": from_ts,
                "to": to_ts,
            },
            credentials,
        )

        if raw.get("s") != "ok":
            raise EmptyDataError(f"Finnhub returned no candle data for {query.symbol}.")

        bars = []
        for t, o, h, l, c, v in zip(
            raw["t"], raw["o"], raw["h"], raw["l"], raw["c"], raw["v"]
        ):
            bars.append({
                "date": datetime.fromtimestamp(t, tz=timezone.utc),
                "open": o,
                "high": h,
                "low": l,
                "close": c,
                "volume": v,
            })
        return bars

    @staticmethod
    def transform_data(
        query: FinnhubEquityHistoricalQueryParams,
        data: list[dict],
        **kwargs: Any,
    ) -> list[FinnhubEquityHistoricalData]:
        return [FinnhubEquityHistoricalData.model_validate(d) for d in data]
