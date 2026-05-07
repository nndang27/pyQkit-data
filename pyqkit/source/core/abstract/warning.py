"""Warning models."""

from warnings import WarningMessage

from pydantic import BaseModel


class Warning_(BaseModel):
    """Pydantic model for a captured warning."""

    category: str
    message: str


def cast_warning(w: WarningMessage) -> Warning_:
    """Cast a stdlib WarningMessage to the pydantic Warning_ model."""
    return Warning_(
        category=w.category.__name__,
        message=str(w.message),
    )


class DataWarning(Warning):
    """Base class for data provider warnings."""
