"""Key Executives Standard Model."""

from pydantic import BaseModel, ConfigDict, Field, field_validator


class KeyExecutivesQueryParams(BaseModel):
    """Query params for company key executives."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class KeyExecutivesData(BaseModel):
    """One key executive record."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    title: str = Field(description="Job title / designation.")
    name: str = Field(description="Full name.")
    pay: int | None = Field(default=None, description="Total compensation.")
    currency_pay: str | None = Field(default=None, description="Currency of compensation.")
    gender: str | None = Field(default=None, description="Gender.")
    year_born: int | None = Field(default=None, description="Birth year.")
