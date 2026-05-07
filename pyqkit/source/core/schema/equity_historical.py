"""Equity Historical Price Standard Model."""

from datetime import date as dateType, datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EquityHistoricalQueryParams(BaseModel):
    """Query params for equity historical price."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")
    start_date: dateType | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: dateType | None = Field(default=None, description="End date (YYYY-MM-DD).")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class EquityHistoricalData(BaseModel):
    """One OHLCV bar for a stock."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date: dateType | datetime = Field(description="Date or datetime of the bar.")
    open: float = Field(description="Opening price.")
    high: float = Field(description="Highest price.")
    low: float = Field(description="Lowest price.")
    close: float = Field(description="Closing price.")
    volume: float | int | None = Field(default=None, description="Trading volume.")
    vwap: float | None = Field(default=None, description="Volume-weighted average price.")

    @field_validator("date", mode="before", check_fields=False)
    @classmethod
    def date_validate(cls, v):
        from dateutil import parser  # pylint: disable=import-outside-toplevel
        if ":" in str(v):
            return parser.isoparse(str(v))
        return parser.parse(str(v)).date()
