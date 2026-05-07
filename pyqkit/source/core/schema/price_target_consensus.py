"""Price Target Consensus Standard Model."""

from pydantic import BaseModel, ConfigDict, Field, field_validator


class PriceTargetConsensusQueryParams(BaseModel):
    """Query params for analyst price target consensus."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str | None = Field(default=None, description="Ticker symbol to query.")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v):
        return v.upper() if v else None


class PriceTargetConsensusData(BaseModel):
    """Analyst consensus price targets for one stock."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol.")
    name: str | None = Field(default=None, description="Company name.")
    target_high: float | None = Field(default=None, description="Highest analyst price target.")
    target_low: float | None = Field(default=None, description="Lowest analyst price target.")
    target_consensus: float | None = Field(default=None, description="Mean consensus price target.")
    target_median: float | None = Field(default=None, description="Median price target.")
