"""Index Search Standard Model."""

from pydantic import BaseModel, ConfigDict, Field


class IndexSearchQueryParams(BaseModel):
    """Query params for index search."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    query: str = Field(default="", description="Search term (index name or partial symbol).")
    is_symbol: bool = Field(default=False, description="If True, search by exact ticker symbol.")


class IndexSearchData(BaseModel):
    """One index search result."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Index ticker symbol.")
    name: str = Field(description="Full name of the index.")
