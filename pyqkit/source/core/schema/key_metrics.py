"""Key Metrics Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, field_validator


class KeyMetricsQueryParams(BaseModel):
    """Query params for key financial metrics."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class KeyMetricsData(BaseModel):
    """Key valuation and financial metrics for one period."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    period_ending: dateType | None = Field(default=None, description="End date of the reporting period.")
    fiscal_year: int | None = Field(default=None, description="Fiscal year.")
    fiscal_period: str | None = Field(default=None, description="Fiscal period (e.g. Q1, annual).")
    currency: str | None = Field(default=None, description="Reporting currency.")
    market_cap: int | float | None = Field(default=None, description="Market capitalization.")
