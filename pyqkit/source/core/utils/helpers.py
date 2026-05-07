"""Simplified provider helpers — removes SSL/proxy/SystemService complexity."""

import asyncio
import re
from datetime import datetime, timezone
from inspect import iscoroutinefunction
from typing import Any, Callable, Literal

import aiohttp


# ── User-Agent ────────────────────────────────────────────────────────────────

def get_user_agent() -> str:
    return (
        "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) "
        "AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/122.0.0.0 Safari/537.36"
    )


# ── Async helpers ─────────────────────────────────────────────────────────────

async def amake_request(
    url: str,
    method: Literal["GET", "POST"] = "GET",
    timeout: int = 10,
    response_callback: Callable | None = None,
    **kwargs,
) -> dict | list[dict]:
    """Make a single async HTTP request and return JSON."""
    kwargs.pop("preferences", None)
    kwargs.pop("with_session", None)
    session = kwargs.pop("session", None)
    should_close = session is None

    headers = kwargs.pop("headers", {"User-Agent": get_user_agent()})
    if "User-Agent" not in headers:
        headers["User-Agent"] = get_user_agent()

    async def _default_callback(response):
        content_type = response.headers.get("Content-Type", "")
        if "application/json" in content_type:
            return await response.json()
        return await response.text()

    if session is None:
        session = aiohttp.ClientSession(headers=headers)

    try:
        async with session.request(method, url, timeout=aiohttp.ClientTimeout(total=timeout)) as resp:
            if response_callback:
                return await response_callback(resp, session)
            return await _default_callback(resp)
    finally:
        if should_close:
            await session.close()


async def amake_requests(
    urls: str | list[str],
    response_callback: Callable | None = None,
    **kwargs,
) -> list:
    """Make multiple async HTTP requests concurrently."""
    urls = [urls] if isinstance(urls, str) else urls
    kwargs.pop("session", None)

    results = []
    exceptions = []

    async with aiohttp.ClientSession(headers={"User-Agent": get_user_agent()}) as session:
        for result in await asyncio.gather(
            *[amake_request(url, session=session, response_callback=response_callback, **kwargs) for url in urls],
            return_exceptions=True,
        ):
            if isinstance(result, Exception):
                exceptions.append(result)
            elif result:
                if isinstance(result, list):
                    results.extend(result)
                else:
                    results.append(result)

    if exceptions and not results:
        raise exceptions[0]

    return results


def make_request(url: str, method: str = "GET", **kwargs) -> Any:
    """Make a synchronous HTTP request."""
    import requests  # pylint: disable=import-outside-toplevel
    headers = kwargs.pop("headers", {"User-Agent": get_user_agent()})
    if "User-Agent" not in headers:
        headers["User-Agent"] = get_user_agent()
    timeout = kwargs.pop("timeout", 10)
    response = requests.request(method, url, headers=headers, timeout=timeout, **kwargs)
    response.raise_for_status()
    return response


# ── Async/sync bridges ────────────────────────────────────────────────────────

async def maybe_coroutine(func: Callable, **kwargs) -> Any:
    """Call func with kwargs; await if coroutine, else call normally."""
    if iscoroutinefunction(func):
        return await func(**kwargs)
    return func(**kwargs)


def run_async(func: Callable, *args, **kwargs) -> Any:
    """Run an async function synchronously."""
    return asyncio.run(func(*args, **kwargs))


# ── String utilities ──────────────────────────────────────────────────────────

def to_snake_case(string: str) -> str:
    """Convert CamelCase or PascalCase to snake_case."""
    string = re.sub(r"((?<=[a-z0-9])[A-Z]|(?!^)[A-Z](?=[a-z]))", r"_\1", string)
    return string.lower()


# ── Date utilities ────────────────────────────────────────────────────────────

def safe_fromtimestamp(ts: int | float | None, tz=None) -> datetime | None:
    """Safely convert a Unix timestamp to datetime."""
    if ts is None:
        return None
    try:
        tz = tz or timezone.utc
        return datetime.fromtimestamp(ts, tz=tz)
    except (OSError, OverflowError, ValueError):
        return None


# ── Query utilities ───────────────────────────────────────────────────────────

def get_querystring(items: dict, exclude: list[str]) -> str:
    """Turn a dictionary into a query string, excluding the given keys."""
    for key in exclude:
        items.pop(key, None)

    parts = []
    for key, value in items.items():
        if value is None:
            continue
        if isinstance(value, list):
            for item in value:
                parts.append(f"{key}={item}")
        else:
            parts.append(f"{key}={value}")

    return "&".join(parts)


def check_item(item: str, allowed: list[str], threshold: float = 0.75) -> None:
    """Check if an item is in a list of allowed items."""
    if item not in allowed:
        from difflib import SequenceMatcher  # pylint: disable=import-outside-toplevel
        similarities = [(c, SequenceMatcher(None, item, c).ratio()) for c in allowed]
        similar, score = max(similarities, key=lambda x: x[1])
        if score > threshold:
            raise ValueError(f"'{item}' is not available. Did you mean '{similar}'?")
        raise ValueError(f"'{item}' is not available.")


# ── Data utilities ────────────────────────────────────────────────────────────

def flatten_dict(data: dict, parent_key: str = "", sep: str = "_") -> dict:
    """Flatten a nested dictionary."""
    items = []
    for k, v in data.items():
        new_key = f"{parent_key}{sep}{k}" if parent_key else k
        if isinstance(v, dict):
            items.extend(flatten_dict(v, new_key, sep=sep).items())
        else:
            items.append((new_key, v))
    return dict(items)
