"""Crypto Historical Price Standard Model."""

from datetime import date as dateType, datetime

from dateutil import parser
from pydantic import BaseModel, ConfigDict, Field, field_validator


class CryptoHistoricalQueryParams(BaseModel):
    """Query params for crypto historical price."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query (e.g. BTC-USD).")
    start_date: dateType | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: dateType | None = Field(default=None, description="End date (YYYY-MM-DD).")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def _to_upper(cls, v):
        return str(v).upper()


class CryptoHistoricalData(BaseModel):
    """One OHLCV bar for a crypto pair."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date: dateType | datetime = Field(description="Date or datetime of the bar.")
    open: float | None = Field(default=None, description="Opening price.")
    high: float | None = Field(default=None, description="Highest price.")
    low: float | None = Field(default=None, description="Lowest price.")
    close: float = Field(description="Closing price.")
    volume: float | None = Field(default=None, description="Trading volume.")
    vwap: float | None = Field(default=None, description="Volume-weighted average price.")

    @field_validator("date", mode="before", check_fields=False)
    @classmethod
    def date_validate(cls, v):
        if ":" in str(v):
            return parser.isoparse(str(v))
        return parser.parse(str(v)).date()
