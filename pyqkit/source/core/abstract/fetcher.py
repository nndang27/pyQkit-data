"""Simplified Fetcher — replaces the complex Generic[Q, R] version.

Key differences from original:
- No Generic[Q, R] / TypeVar boilerplate
- No classproperty descriptor
- No RegistryMap introspection support
- Adds fetch_sync() and to_dataframe() for convenience
- Still enforces T→E→T contract via __init_subclass__
"""

import asyncio
from inspect import iscoroutinefunction
from typing import Any

import pandas as pd

from .annotated_result import AnnotatedResult


class Fetcher:
    """Base class for all data fetchers. Implements the T→E→T pipeline.

    Subclass must implement:
      - transform_query(params)  → validated query object or dict
      - extract_data(query, credentials) OR aextract_data(query, credentials)
      - transform_data(query, data, **kwargs) → typed list or DataFrame

    Supports legacy Generic syntax: `Fetcher[QueryParams, ReturnType]` is a no-op.

    Usage:
        result = await MyFetcher.fetch_data({"symbol": "AAPL"})
        df     = MyFetcher.to_dataframe(result)
        df     = MyFetcher.fetch_df_sync({"symbol": "AAPL"})
    """

    require_credentials: bool = True

    # Support legacy Fetcher[Q, R] syntax without inheriting from Generic
    def __class_getitem__(cls, params):
        """Allow Fetcher[QueryParams, ReturnType] without Generic — returns cls unchanged."""
        return cls

    # ── T1 ───────────────────────────────────────────────────────────────────
    @staticmethod
    def transform_query(params: dict[str, Any]) -> Any:
        """Validate + normalize params into a query object."""
        raise NotImplementedError

    # ── E ────────────────────────────────────────────────────────────────────
    @staticmethod
    async def aextract_data(query: Any, credentials: dict[str, str] | None) -> Any:
        """Async: call vendor API, return raw data. Override this or extract_data."""

    @staticmethod
    def extract_data(query: Any, credentials: dict[str, str] | None) -> Any:
        """Sync: call vendor API, return raw data. Override this or aextract_data."""

    # ── T2 ───────────────────────────────────────────────────────────────────
    @staticmethod
    def transform_data(query: Any, data: Any, **kwargs) -> Any:
        """Map raw vendor data → typed list, DataFrame, or AnnotatedResult."""
        raise NotImplementedError

    # ── Enforcement ──────────────────────────────────────────────────────────
    def __init_subclass__(cls, *args, **kwargs):
        super().__init_subclass__(*args, **kwargs)
        if cls.aextract_data != Fetcher.aextract_data:
            # Async version provided → use it as the default extract_data
            cls.extract_data = cls.aextract_data  # type: ignore[method-assign]
        elif cls.extract_data == Fetcher.extract_data:
            raise NotImplementedError(
                f"{cls.__name__} must implement extract_data or aextract_data."
            )

    # ── Orchestrator ─────────────────────────────────────────────────────────
    @classmethod
    async def fetch_data(
        cls,
        params: dict[str, Any],
        credentials: dict[str, str] | None = None,
        **kwargs,
    ) -> Any:
        """Run full T→E→T pipeline asynchronously."""
        query = cls.transform_query(params=params)
        if iscoroutinefunction(cls.extract_data):
            data = await cls.extract_data(query=query, credentials=credentials, **kwargs)
        else:
            data = cls.extract_data(query=query, credentials=credentials, **kwargs)
        return cls.transform_data(query=query, data=data, **kwargs)

    @classmethod
    def fetch_sync(
        cls,
        params: dict[str, Any],
        credentials: dict[str, str] | None = None,
        **kwargs,
    ) -> Any:
        """Sync wrapper — convenience for notebooks and scripts."""
        return asyncio.run(cls.fetch_data(params, credentials, **kwargs))

    # ── Output helpers ────────────────────────────────────────────────────────
    @classmethod
    def to_dataframe(cls, result: Any) -> pd.DataFrame:
        """Convert any fetch_data result to a pandas DataFrame.

        Handles:
        - AnnotatedResult (unwrap .result first)
        - Objects with .dataframe property (e.g. OptionsChainsData)
        - pd.DataFrame (pass through)
        - list of Pydantic models → pd.DataFrame via model_dump
        - list of dicts → pd.DataFrame
        - single Pydantic model with dict-based model_dump → pd.DataFrame
        - single Pydantic model with list-based model_dump (OptionsChainsData) → pd.DataFrame
        """
        if isinstance(result, AnnotatedResult):
            result = result.result

        if isinstance(result, pd.DataFrame):
            return result

        # Models with a built-in .dataframe property (e.g. OptionsChainsData)
        if hasattr(result, "dataframe") and not isinstance(result, type):
            try:
                df = result.dataframe
                if isinstance(df, pd.DataFrame):
                    return df
            except Exception:
                pass

        if isinstance(result, list):
            if not result:
                return pd.DataFrame()
            first = result[0]
            if hasattr(first, "model_dump"):
                dumped = first.model_dump()
                if isinstance(dumped, dict):
                    return pd.DataFrame([r.model_dump() for r in result])
                # model_dump returns non-dict (unusual) — try direct DataFrame
                return pd.DataFrame(result)
            if isinstance(first, dict):
                return pd.DataFrame(result)
            return pd.DataFrame(result)

        if hasattr(result, "model_dump"):
            dumped = result.model_dump()
            if isinstance(dumped, dict):
                # Check if all values are lists of same length → columnar format
                if all(isinstance(v, list) for v in dumped.values()):
                    return pd.DataFrame(dumped)
                return pd.DataFrame([dumped])
            if isinstance(dumped, list):
                # model_serializer returns list of records
                return pd.DataFrame(dumped)

        if isinstance(result, dict):
            return pd.DataFrame([result])

        return pd.DataFrame()

    @classmethod
    def fetch_df_sync(
        cls,
        params: dict[str, Any],
        credentials: dict[str, str] | None = None,
        **kwargs,
    ) -> pd.DataFrame:
        """Fetch data and return as DataFrame synchronously."""
        result = cls.fetch_sync(params, credentials, **kwargs)
        return cls.to_dataframe(result)
