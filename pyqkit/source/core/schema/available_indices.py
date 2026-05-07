"""Available Indices Standard Model."""

from pydantic import BaseModel, ConfigDict, Field


class AvailableIndicesQueryParams(BaseModel):
    """Query params for available indices — no input required."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)


class AvailableIndicesData(BaseModel):
    """One index entry."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Ticker symbol of the index.")
    name: str | None = Field(default=None, description="Name of the index.")
    exchange: str | None = Field(default=None, description="Exchange where the index is listed.")
    currency: str | None = Field(default=None, description="Currency the index is quoted in.")
