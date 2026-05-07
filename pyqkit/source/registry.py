"""Provider registry exposed under `dangdatastream.source.registry`.

This file is packaged as `dangdatastream.source.registry` (see `pyproject.toml` package_dir).
It keeps the existing interface but uses package imports (no sys.path bootstrapping).
"""

from __future__ import annotations

import asyncio
from typing import Any

import pandas as pd

# Providers packaged under dangdatastream.source.providers.<name>.*_provider
from dangdatastream.source.providers.yfinance.yfinance_provider.models.equity_historical import (
    YFinanceEquityHistoricalFetcher,
)
from dangdatastream.source.providers.yfinance.yfinance_provider.models.equity_quote import (
    YFinanceEquityQuoteFetcher,
)
from dangdatastream.source.providers.yfinance.yfinance_provider.models.options_chains import (
    YFinanceOptionsChainsFetcher,
)

from dangdatastream.source.providers.finnhub.finnhub_provider.models.equity_quote import (
    FinnhubEquityQuoteFetcher,
)
from dangdatastream.source.providers.finnhub.finnhub_provider.models.equity_historical import (
    FinnhubEquityHistoricalFetcher,
)


def _get_registry() -> dict[str, dict[str, type]]:
    return {
        "yfinance": {
            "equity_historical": YFinanceEquityHistoricalFetcher,
            "equity_quote": YFinanceEquityQuoteFetcher,
            "options_chains": YFinanceOptionsChainsFetcher,
        },
        "finnhub": {
            "equity_quote": FinnhubEquityQuoteFetcher,
            "equity_historical": FinnhubEquityHistoricalFetcher,
        },
    }


_REGISTRY: dict | None = None


def get_registry() -> dict[str, dict[str, type]]:
    global _REGISTRY
    if _REGISTRY is None:
        _REGISTRY = _get_registry()
    return _REGISTRY


def list_providers() -> list[str]:
    return list(get_registry().keys())


def list_models(provider: str) -> list[str]:
    return list(get_registry().get(provider, {}).keys())


def get_fetcher(provider: str, model: str):
    registry = get_registry()
    if provider not in registry:
        raise KeyError(f"Provider '{provider}' not found. Available: {list(registry)}")
    if model not in registry[provider]:
        raise KeyError(f"Model '{model}' not found in '{provider}'. Available: {list(registry[provider])}")
    return registry[provider][model]


async def execute(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs: Any,
):
    fetcher = get_fetcher(provider, model)
    return await fetcher.fetch_data(params, credentials, **kwargs)


async def execute_df(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs: Any,
) -> pd.DataFrame:
    fetcher = get_fetcher(provider, model)
    result = await fetcher.fetch_data(params, credentials, **kwargs)
    return fetcher.to_dataframe(result)


def execute_sync(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs: Any,
):
    return asyncio.run(execute(provider, model, params, credentials, **kwargs))


def execute_df_sync(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs: Any,
) -> pd.DataFrame:
    return asyncio.run(execute_df(provider, model, params, credentials, **kwargs))

async def execute(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs,
):
    """Fetch data asynchronously. Returns typed result (list, AnnotatedResult, etc.)."""
    fetcher = get_fetcher(provider, model)
    return await fetcher.fetch_data(params, credentials, **kwargs)


async def execute_df(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs,
) -> pd.DataFrame:
    """Fetch data and return as DataFrame."""
    fetcher = get_fetcher(provider, model)
    result = await fetcher.fetch_data(params, credentials, **kwargs)
    return fetcher.to_dataframe(result)


def execute_sync(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs,
):
    """Sync version of execute()."""
    return asyncio.run(execute(provider, model, params, credentials, **kwargs))


def execute_df_sync(
    provider: str,
    model: str,
    params: dict,
    credentials: dict | None = None,
    **kwargs,
) -> pd.DataFrame:
    """Sync version of execute_df(). Most convenient for notebooks and scripts."""
    return asyncio.run(execute_df(provider, model, params, credentials, **kwargs))
