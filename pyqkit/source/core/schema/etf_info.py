"""ETF Info Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EtfInfoQueryParams(BaseModel):
    """Query params for ETF info."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="ETF ticker symbol to query.")

    @field_validator("symbol")
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class EtfInfoData(BaseModel):
    """ETF profile / overview data."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="ETF ticker symbol.")
    name: str | None = Field(description="Name of the ETF.")
    issuer: str | None = Field(default=None, description="Fund issuer / sponsor.")
    domicile: str | None = Field(default=None, description="Domicile country of the ETF.")
    website: str | None = Field(default=None, description="ETF website URL.")
    description: str | None = Field(default=None, description="Fund description / investment objective.")
    inception_date: dateType | None = Field(default=None, description="Fund inception date.")
