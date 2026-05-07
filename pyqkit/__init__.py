"""dangdatastream library.

Top-level package for producer–bus–consumer streaming components.
"""

from __future__ import annotations

from typing import Any


def get_quote(*args, **kwargs) -> Any:
    from .get import get_quote as _get_quote

    return _get_quote(*args, **kwargs)


def get_historical(*args, **kwargs) -> Any:
    from .get import get_historical as _get_historical

    return _get_historical(*args, **kwargs)


def stream_realtime(*args, **kwargs) -> Any:
    from .get import stream_realtime as _stream_realtime

    return _stream_realtime(*args, **kwargs)


__all__ = ["bus", "consumer", "producer", "source", "get_quote", "get_historical", "stream_realtime"]


