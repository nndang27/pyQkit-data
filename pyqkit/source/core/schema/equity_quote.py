"""Equity Quote Standard Model."""

from datetime import datetime

from pydantic import BaseModel, ConfigDict, Field, field_validator


class EquityQuoteQueryParams(BaseModel):
    """Query params for real-time / delayed equity quote."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class EquityQuoteData(BaseModel):
    """Current quote snapshot for a stock."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    asset_type: str | None = Field(default=None, description="Asset type (stock, ETF, etc.).")
    name: str | None = Field(default=None, description="Company or asset name.")
    exchange: str | None = Field(default=None, description="Exchange name or code.")
    bid: float | None = Field(default=None, description="Best bid price.")
    bid_size: int | None = Field(default=None, description="Bid size in round lots (100 shares each).")
    bid_exchange: str | None = Field(default=None, description="Exchange of the bid.")
    ask: float | None = Field(default=None, description="Best ask price.")
    ask_size: int | None = Field(default=None, description="Ask size in round lots.")
    ask_exchange: str | None = Field(default=None, description="Exchange of the ask.")
    quote_conditions: str | int | list[str] | list[int] | None = Field(default=None, description="Quote condition codes.")
    quote_indicators: str | int | list[str] | list[int] | None = Field(default=None, description="Quote indicator codes.")
    sales_conditions: str | int | list[str] | list[int] | None = Field(default=None, description="Sale condition codes.")
    sequence_number: int | None = Field(default=None, description="Message sequence number.")
    market_center: str | None = Field(default=None, description="Market center ID.")
    participant_timestamp: datetime | None = Field(default=None, description="Exchange-generated quote timestamp.")
    trf_timestamp: datetime | None = Field(default=None, description="Trade Reporting Facility timestamp.")
    sip_timestamp: datetime | None = Field(default=None, description="SIP received timestamp.")
    last_price: float | None = Field(default=None, description="Last trade price.")
    last_tick: str | None = Field(default=None, description="Up or down tick.")
    last_size: int | None = Field(default=None, description="Last trade size.")
    last_timestamp: datetime | None = Field(default=None, description="Timestamp of last trade.")
    open: float | None = Field(default=None, description="Day open price.")
    high: float | None = Field(default=None, description="Day high price.")
    low: float | None = Field(default=None, description="Day low price.")
    close: float | None = Field(default=None, description="Day close price.")
    volume: int | float | None = Field(default=None, description="Day trading volume.")
    exchange_volume: int | float | None = Field(default=None, description="Exchange-specific volume.")
    prev_close: float | None = Field(default=None, description="Previous session close price.")
    change: float | None = Field(default=None, description="Price change from previous close.")
    change_percent: float | None = Field(default=None, description="Percent change from previous close.")
    year_high: float | None = Field(default=None, description="52-week high.")
    year_low: float | None = Field(default=None, description="52-week low.")
