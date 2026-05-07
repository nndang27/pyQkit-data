"""Index Historical Standard Model."""

from datetime import date as dateType, datetime

from dateutil import parser
from pydantic import BaseModel, ConfigDict, Field, field_validator


class IndexHistoricalQueryParams(BaseModel):
    """Query params for index historical price."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Index symbol to query.")
    start_date: dateType | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: dateType | None = Field(default=None, description="End date (YYYY-MM-DD).")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class IndexHistoricalData(BaseModel):
    """One OHLCV bar for an index."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str | None = Field(default=None, description="Index symbol.")
    date: dateType | datetime = Field(description="Date or datetime of the bar.")
    open: float | None = Field(default=None, description="Opening value.")
    high: float | None = Field(default=None, description="Highest value.")
    low: float | None = Field(default=None, description="Lowest value.")
    close: float | None = Field(default=None, description="Closing value.")
    volume: int | float | None = Field(default=None, description="Trading volume.")

    @field_validator("date", mode="before", check_fields=False)
    @classmethod
    def date_validate(cls, v):
        if ":" in str(v):
            return parser.isoparse(str(v))
        return parser.parse(str(v)).date()
