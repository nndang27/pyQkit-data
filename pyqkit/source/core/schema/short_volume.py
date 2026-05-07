"""Short Volume Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field


class ShortVolumeQueryParams(BaseModel):
    """Query params for short volume data."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")


class ShortVolumeData(BaseModel):
    """Daily short volume data for one stock."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date: dateType | None = Field(default=None, description="Trade date.")
    market: str | None = Field(
        default=None,
        description="Reporting facility ID (N=NYSE TRF, Q=NASDAQ TRF Carteret, B=NASDAQ TRF Chicago, D=FINRA ADF).",
    )
    short_volume: int | None = Field(default=None, description="Short sale volume during regular hours.")
    short_exempt_volume: int | None = Field(default=None, description="Short-sale exempt volume.")
    total_volume: int | None = Field(default=None, description="Total reported volume during regular hours.")
