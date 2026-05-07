"""Equity Performance Standard Model."""

from typing import Literal

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EquityPerformanceQueryParams(BaseModel):
    """Query params for equity performance (gainers / losers / active)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    sort: Literal["asc", "desc"] = Field(default="desc", description="Sort order.")

    @field_validator("sort", mode="before", check_fields=False)
    @classmethod
    def to_lower(cls, v: str | None) -> str | None:
        return v.lower() if v else v


class EquityPerformanceData(BaseModel):
    """One equity in a performance screener (gainers / losers / most active)."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    name: str | None = Field(default=None, description="Company name.")
    price: float = Field(description="Last price.")
    change: float = Field(description="Price change from previous close.")
    percent_change: float = Field(description="Percent change from previous close.")
    volume: int | float | None = Field(default=None, description="Trading volume.")
