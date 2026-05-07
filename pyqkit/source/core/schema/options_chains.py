"""Options Chains Standard Model."""

from datetime import date as dateType, datetime

from ..utils.options_chains_properties import OptionsChainsProperties
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_serializer


class OptionsChainsQueryParams(BaseModel):
    """Query params for options chains."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Underlying ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v: str) -> str:
        return v.upper()


class OptionsChainsData(OptionsChainsProperties):
    """Full options chain for one underlying.

    Data is stored column-oriented (each field is a list) to match how vendors
    return bulk options data efficiently.

    Use `.dataframe` for a row-oriented pandas DataFrame.
    Use `.expirations`, `.strikes`, `.has_iv`, `.has_greeks` for quick introspection.
    Use `.filter_data(...)`, `.straddle(...)`, `.strangle(...)` for analysis.
    """

    underlying_symbol: list[str | None] = Field(default_factory=list, description="Underlying symbol.")
    underlying_price: list[float | None] = Field(default_factory=list, description="Underlying stock price.")
    contract_symbol: list[str] = Field(description="OCC contract symbol.")
    eod_date: list[dateType | None] = Field(default_factory=list, description="End-of-day date for the chain.")
    expiration: list[dateType] = Field(description="Contract expiration date.")
    dte: list[int | None] = Field(default_factory=list, description="Days to expiration.")
    strike: list[float] = Field(description="Strike price.")
    option_type: list[str] = Field(description="'call' or 'put'.")
    contract_size: list[int | float | None] = Field(default_factory=list, description="Shares per contract.")
    open_interest: list[int | float | None] = Field(default_factory=list, description="Open interest.")
    volume: list[int | float | None] = Field(default_factory=list, description="Trading volume.")
    theoretical_price: list[float | None] = Field(default_factory=list, description="Theoretical option price.")
    last_trade_price: list[float | None] = Field(default_factory=list, description="Last traded price.")
    last_trade_size: list[int | float | None] = Field(default_factory=list, description="Last trade size.")
    last_trade_time: list[datetime | None] = Field(default_factory=list, description="Last trade timestamp.")
    tick: list[str | None] = Field(default_factory=list, description="Up or down tick.")
    bid: list[float | None] = Field(default_factory=list, description="Best bid price.")
    bid_size: list[int | float | None] = Field(default_factory=list, description="Bid size.")
    bid_time: list[datetime | None] = Field(default_factory=list, description="Bid timestamp.")
    bid_exchange: list[str | None] = Field(default_factory=list, description="Bid exchange.")
    ask: list[float | None] = Field(default_factory=list, description="Best ask price.")
    ask_size: list[int | float | None] = Field(default_factory=list, description="Ask size.")
    ask_time: list[datetime | None] = Field(default_factory=list, description="Ask timestamp.")
    ask_exchange: list[str | None] = Field(default_factory=list, description="Ask exchange.")
    mark: list[float | None] = Field(default_factory=list, description="Mid-price (bid+ask)/2.")
    open: list[float | None] = Field(default_factory=list, description="Day open price.")
    open_bid: list[float | None] = Field(default_factory=list, description="Opening bid.")
    open_ask: list[float | None] = Field(default_factory=list, description="Opening ask.")
    high: list[float | None] = Field(default_factory=list, description="Day high price.")
    bid_high: list[float | None] = Field(default_factory=list, description="Day high bid.")
    ask_high: list[float | None] = Field(default_factory=list, description="Day high ask.")
    low: list[float | None] = Field(default_factory=list, description="Day low price.")
    bid_low: list[float | None] = Field(default_factory=list, description="Day low bid.")
    ask_low: list[float | None] = Field(default_factory=list, description="Day low ask.")
    close: list[float | None] = Field(default_factory=list, description="Day close price.")
    close_size: list[int | float | None] = Field(default_factory=list, description="Close trade size.")
    close_time: list[datetime | None] = Field(default_factory=list, description="Close trade time.")
    close_bid: list[float | None] = Field(default_factory=list, description="Closing bid.")
    close_bid_size: list[int | float | None] = Field(default_factory=list, description="Closing bid size.")
    close_bid_time: list[datetime | None] = Field(default_factory=list, description="Closing bid time.")
    close_ask: list[float | None] = Field(default_factory=list, description="Closing ask.")
    close_ask_size: list[int | float | None] = Field(default_factory=list, description="Closing ask size.")
    close_ask_time: list[datetime | None] = Field(default_factory=list, description="Closing ask time.")
    prev_close: list[float | None] = Field(default_factory=list, description="Previous close price.")
    change: list[float | None] = Field(default_factory=list, description="Price change.")
    change_percent: list[float | None] = Field(default_factory=list, description="Percent change.")
    implied_volatility: list[float | None] = Field(default_factory=list, description="Implied volatility.")
    delta: list[float | None] = Field(default_factory=list, description="Delta greek.")
    gamma: list[float | None] = Field(default_factory=list, description="Gamma greek.")
    theta: list[float | None] = Field(default_factory=list, description="Theta greek.")
    vega: list[float | None] = Field(default_factory=list, description="Vega greek.")
    rho: list[float | None] = Field(default_factory=list, description="Rho greek.")

    @field_validator("expiration", mode="before", check_fields=False)
    @classmethod
    def _date_validate(cls, v):
        if isinstance(v[0], datetime):
            return [datetime.strftime(d, "%Y-%m-%d") if d else None for d in v]
        if isinstance(v[0], str):
            return [datetime.strptime(d, "%Y-%m-%d") if d else None for d in v]
        return v

    @model_serializer
    def model_serialize(self):
        """Serialize to a list of per-contract records (row-oriented)."""
        data: dict = {}
        for field in self.model_fields:
            value = getattr(self, field)
            if isinstance(value, list):
                if value:
                    if isinstance(value[0], datetime):
                        data[field] = [str(v) if v else None for v in value]
                    else:
                        data[field] = value
            else:
                data[field] = value
        return [dict(zip(data.keys(), values)) for values in zip(*data.values())]
