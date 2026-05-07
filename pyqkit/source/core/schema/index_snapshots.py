"""Index Snapshots Standard Model."""

from pydantic import BaseModel, ConfigDict, Field


class IndexSnapshotsQueryParams(BaseModel):
    """Query params for index snapshots."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    region: str = Field(default="us", description="Region filter (e.g. us, eu).")


class IndexSnapshotsData(BaseModel):
    """Current snapshot for one index."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Index ticker symbol.")
    name: str | None = Field(default=None, description="Name of the index.")
    currency: str | None = Field(default=None, description="Quote currency.")
    price: float | None = Field(default=None, description="Current price / level.")
    open: float | None = Field(default=None, description="Day open.")
    high: float | None = Field(default=None, description="Day high.")
    low: float | None = Field(default=None, description="Day low.")
    close: float | None = Field(default=None, description="Day close.")
    volume: int | None = Field(default=None, description="Day volume.")
    prev_close: float | None = Field(default=None, description="Previous session close.")
    change: float | None = Field(default=None, description="Point change from previous close.")
    change_percent: float | None = Field(default=None, description="Percent change from previous close.")
