"""Equity Screener Standard Model."""

from pydantic import BaseModel, ConfigDict, Field


class EquityScreenerQueryParams(BaseModel):
    """Query params for equity screener — provider-specific filters go in subclass."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class EquityScreenerData(BaseModel):
    """One row from a screener result."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    name: str | None = Field(default=None, description="Company name.")
