"""Equity Info Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EquityInfoQueryParams(BaseModel):
    """Query params for equity company info."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class EquityInfoData(BaseModel):
    """Company overview / profile data."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    name: str | None = Field(default=None, description="Common name of the company.")
    cik: str | None = Field(default=None, description="SEC Central Index Key.")
    cusip: str | None = Field(default=None, description="CUSIP identifier.")
    isin: str | None = Field(default=None, description="International Securities Identification Number.")
    lei: str | None = Field(default=None, description="Legal Entity Identifier.")
    legal_name: str | None = Field(default=None, description="Official legal name.")
    stock_exchange: str | None = Field(default=None, description="Primary exchange.")
    sic: int | None = Field(default=None, description="Standard Industrial Classification code.")
    short_description: str | None = Field(default=None, description="Short company description.")
    long_description: str | None = Field(default=None, description="Long company description.")
    ceo: str | None = Field(default=None, description="Chief Executive Officer.")
    company_url: str | None = Field(default=None, description="Company website URL.")
    business_address: str | None = Field(default=None, description="Headquarters address.")
    mailing_address: str | None = Field(default=None, description="Mailing address.")
    business_phone_no: str | None = Field(default=None, description="Headquarters phone number.")
    hq_address1: str | None = Field(default=None, description="Headquarters street address line 1.")
    hq_address2: str | None = Field(default=None, description="Headquarters street address line 2.")
    hq_address_city: str | None = Field(default=None, description="Headquarters city.")
    hq_address_postal_code: str | None = Field(default=None, description="Headquarters postal code.")
    hq_state: str | None = Field(default=None, description="Headquarters state.")
    hq_country: str | None = Field(default=None, description="Headquarters country.")
    inc_state: str | None = Field(default=None, description="State of incorporation.")
    inc_country: str | None = Field(default=None, description="Country of incorporation.")
    employees: int | None = Field(default=None, description="Number of employees.")
    entity_legal_form: str | None = Field(default=None, description="Legal form of the entity.")
    entity_status: str | None = Field(default=None, description="Active / inactive status.")
    latest_filing_date: dateType | None = Field(default=None, description="Date of latest SEC filing.")
    irs_number: str | None = Field(default=None, description="IRS Employer Identification Number.")
    sector: str | None = Field(default=None, description="Business sector.")
    industry_category: str | None = Field(default=None, description="Industry category.")
    industry_group: str | None = Field(default=None, description="Industry group.")
    template: str | None = Field(default=None, description="Financial statement template.")
    standardized_active: bool | None = Field(default=None, description="Whether the company is active.")
    first_fundamental_date: dateType | None = Field(default=None, description="Date of first fundamental data.")
    last_fundamental_date: dateType | None = Field(default=None, description="Date of last fundamental data.")
    first_stock_price_date: dateType | None = Field(default=None, description="Date of first price data.")
    last_stock_price_date: dateType | None = Field(default=None, description="Date of last price data.")
