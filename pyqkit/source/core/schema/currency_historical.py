"""Currency Historical Price Standard Model."""

from datetime import date as dateType, datetime

from dateutil import parser
from pydantic import BaseModel, ConfigDict, Field, field_validator


class CurrencyHistoricalQueryParams(BaseModel):
    """Query params for currency historical price."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Currency pair symbol (e.g. EURUSD or EUR-USD).")
    start_date: dateType | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: dateType | None = Field(default=None, description="End date (YYYY-MM-DD).")

    @field_validator("symbol", mode="before", check_fields=False)
    def validate_symbol(cls, v: str | list[str] | set[str]):
        if isinstance(v, str):
            return v.upper().replace("-", "")
        return ",".join([s.upper().replace("-", "") for s in list(v)])


class CurrencyHistoricalData(BaseModel):
    """One OHLCV bar for a currency pair."""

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
