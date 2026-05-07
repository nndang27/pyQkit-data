"""Futures Historical Price Standard Model."""

from datetime import date, datetime

from dateutil import parser
from pydantic import BaseModel, ConfigDict, Field, field_validator


class FuturesHistoricalQueryParams(BaseModel):
    """Query params for futures historical price."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Futures symbol to query.")
    start_date: date | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: date | None = Field(default=None, description="End date (YYYY-MM-DD).")
    expiration: str | None = Field(default=None, description="Specific expiry month (YYYY-MM).")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class FuturesHistoricalData(BaseModel):
    """One OHLCV bar for a futures contract."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date: datetime = Field(description="Date or datetime of the bar.")
    open: float = Field(description="Opening price.")
    high: float = Field(description="Highest price.")
    low: float = Field(description="Lowest price.")
    close: float = Field(description="Closing price.")
    volume: float = Field(description="Trading volume.")

    @field_validator("date", mode="before", check_fields=False)
    @classmethod
    def date_validate(cls, v):
        return parser.isoparse(str(v))
