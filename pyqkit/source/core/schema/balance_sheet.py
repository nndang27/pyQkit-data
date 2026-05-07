"""Balance Sheet Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, field_validator


class BalanceSheetQueryParams(BaseModel):
    """Query params for balance sheet."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")
    limit: NonNegativeInt | None = Field(default=None, description="Number of periods to return.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str):
        return v.upper()


class BalanceSheetData(BaseModel):
    """One balance sheet period."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    period_ending: dateType = Field(description="End date of the reporting period.")
    fiscal_period: str | None = Field(default=None, description="Fiscal period (e.g. Q1, annual).")
    fiscal_year: int | None = Field(default=None, description="Fiscal year.")
