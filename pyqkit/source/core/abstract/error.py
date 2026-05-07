"""Base error class."""


class DataError(Exception):
    """Base error for all data provider errors."""

    def __init__(self, original: str | Exception | None = None):
        self.original = original
        super().__init__(str(original))
