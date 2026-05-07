"""Futures Curve Standard Model."""

from datetime import date as dateType

from pydantic import BaseModel, ConfigDict, Field, field_validator


class FuturesCurveQueryParams(BaseModel):
    """Query params for futures term structure / curve."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    symbol: str = Field(description="Futures root symbol (e.g. ES, CL).")
    date: dateType | str | None = Field(default=None, description="Historical date for the curve (YYYY-MM-DD).")

    @field_validator("symbol", mode="before", check_fields=False)
    @classmethod
    def to_upper(cls, v):
        return v.upper()

    @field_validator("date", mode="before", check_fields=False)
    @classmethod
    def _validate_date(cls, v):
        from pandas import to_datetime  # pylint: disable=import-outside-toplevel
        if v is None:
            return None
        if isinstance(v, dateType):
            return v.strftime("%Y-%m-%d")
        new_dates: list = []
        dates = v.split(",") if isinstance(v, str) else list(v)
        for date in dates:
            new_dates.append(to_datetime(date).date().strftime("%Y-%m-%d"))
        return ",".join(new_dates) if new_dates else None


class FuturesCurveData(BaseModel):
    """One point on the futures curve."""

    model_config = ConfigDict(extra="allow", populate_by_name=True)

    date: dateType | None = Field(default=None, description="Date of the curve snapshot.")
    expiration: str = Field(description="Contract expiration month (e.g. 2024-03).")
    price: float = Field(default=None, description="Settlement / last price of the contract.")
