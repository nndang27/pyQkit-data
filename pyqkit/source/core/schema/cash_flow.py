"""Cash Flow Statement Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, field_validator


class CashFlowStatementQueryParams(BaseModel):
    """Query params for cash flow statement."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")
    limit: NonNegativeInt | None = Field(default=5, description="Number of periods to return.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str):
        return v.upper()


class CashFlowStatementData(BaseModel):
    """One cash flow statement period."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    period_ending: dateType = Field(description="End date of the reporting period.")
    fiscal_period: str | None = Field(default=None, description="Fiscal period (e.g. Q1, annual).")
    fiscal_year: int | None = Field(default=None, description="Fiscal year.")
