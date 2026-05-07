"""Historical Dividends Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, field_validator


class HistoricalDividendsQueryParams(BaseModel):
    """Query params for historical dividends."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")
    start_date: dateType | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: dateType | None = Field(default=None, description="End date (YYYY-MM-DD).")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class HistoricalDividendsData(BaseModel):
    """One dividend payment record."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str | None = Field(default=None, description="Ticker symbol.")
    ex_dividend_date: dateType = Field(description="Ex-dividend date.")
    amount: float = Field(description="Dividend amount per share.")
