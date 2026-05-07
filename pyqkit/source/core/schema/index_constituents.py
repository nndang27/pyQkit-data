"""Index Constituents Standard Model."""

from pydantic import BaseModel, ConfigDict, Field, field_validator


class IndexConstituentsQueryParams(BaseModel):
    """Query params for index constituents."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Index symbol (e.g. SPX, NDX).")

    @classmethod
    @field_validator("symbol")
    def _to_upper(cls, v):
        return v.upper()


class IndexConstituentsData(BaseModel):
    """One constituent member of an index."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Constituent ticker symbol.")
    name: str | None = Field(default=None, description="Company name.")
