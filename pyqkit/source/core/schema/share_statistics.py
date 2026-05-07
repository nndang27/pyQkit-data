"""Share Statistics Standard Model."""

from datetime import date as dateType, datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class ShareStatisticsQueryParams(BaseModel):
    """Query params for share statistics."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class ShareStatisticsData(BaseModel):
    """Share float and outstanding shares data."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    date: dateType | datetime | None = Field(default=None, description="Date of the data.")
    free_float: float | None = Field(default=None, description="Percentage of unrestricted / freely-tradable shares.")
    float_shares: int | float | None = Field(default=None, description="Number of shares available to the public.")
    outstanding_shares: int | float | None = Field(default=None, description="Total shares outstanding.")
