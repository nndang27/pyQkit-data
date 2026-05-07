"""Equity Search Standard Model."""

from pydantic import BaseModel, ConfigDict, Field


class EquitySearchQueryParams(BaseModel):
    """Query params for equity symbol search."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    query: str = Field(default="", description="Search term (company name or partial symbol).")
    is_symbol: bool = Field(default=False, description="If True, search by exact ticker symbol.")


class EquitySearchData(BaseModel):
    """One search result row."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str | None = Field(default=None, description="Ticker symbol.")
    name: str | None = Field(default=None, description="Company name.")
