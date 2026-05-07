"""Company News Standard Model."""

from datetime import date as dateType, datetime
from typing import Any

from pydantic import BaseModel, ConfigDict, Field, NonNegativeInt, field_validator


class CompanyNewsQueryParams(BaseModel):
    """Query params for company news."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str | None = Field(default=None, description="Ticker symbol to query.")
    start_date: dateType | None = Field(default=None, description="Start date (YYYY-MM-DD).")
    end_date: dateType | None = Field(default=None, description="End date (YYYY-MM-DD).")
    limit: NonNegativeInt | None = Field(default=None, description="Number of articles to return.")

    @field_validator("symbol", mode="before")
    @classmethod
    def symbols_validate(cls, v):
        return v.upper() if v else None


class CompanyNewsData(BaseModel):
    """One news article."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date: datetime = Field(description="Publication date and time.")
    title: str = Field(description="Headline of the article.")
    author: str | None = Field(default=None, description="Author of the article.")
    excerpt: str | None = Field(default=None, description="Short excerpt from the article.")
    body: str | None = Field(default=None, description="Full body text of the article.")
    images: Any | None = Field(default=None, description="Images associated with the article.")
    url: str = Field(description="URL to the full article.")
    symbols: str | None = Field(default=None, description="Related ticker symbols.")
