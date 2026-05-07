"""Interactive CLI for dangdatastream.

Designed to be beginner-friendly and interview-study friendly:
- clear choices
- minimal dependencies (uses `input()`)
"""

from __future__ import annotations

import os
import sys
import time
from dataclasses import asdict
from getpass import getpass

from dangdatastream.get import Quote, get_historical, get_quote, stream_realtime

try:
    # Auto-load `.env` from current directory (recommended).
    from dotenv import load_dotenv  # type: ignore

    load_dotenv()
except Exception:
    pass


def _prompt(msg: str, default: str | None = None) -> str:
    suffix = f" [{default}]" if default is not None else ""
    s = input(f"{msg}{suffix}: ").strip()
    return s if s else (default or "")


def _prompt_int(msg: str, default: int) -> int:
    while True:
        s = _prompt(msg, str(default))
        try:
            return int(s)
        except ValueError:
            print("Please enter an integer.")


def _prompt_float(msg: str, default: float) -> float:
    while True:
        s = _prompt(msg, str(default))
        try:
            return float(s)
        except ValueError:
            print("Please enter a number.")


def _choose(title: str, options: list[str], default_idx: int = 1) -> str:
    print()
    print(title)
    for i, opt in enumerate(options, start=1):
        print(f"  {i}) {opt}")
    idx = _prompt_int("Choose", default_idx)
    if idx < 1 or idx > len(options):
        return options[default_idx - 1]
    return options[idx - 1]


def _maybe_prompt_api_key(provider: str) -> str | None:
    provider = provider.lower()
    if provider == "finnhub":
        existing = os.environ.get("FINNHUB_API_KEY", "").strip()
        if existing:
            use_existing = _prompt("Use FINNHUB_API_KEY from env? (y/n)", "y").lower().startswith("y")
            if use_existing:
                return None
        print("Enter Finnhub API key (input hidden).")
        key = getpass("FINNHUB_API_KEY: ").strip()
        if not key:
            return None
        os.environ["FINNHUB_API_KEY"] = key
        return key
    return None


def _run_historical() -> None:
    provider = _choose("Historical mode: choose provider", ["yfinance"], default_idx=1)
    symbol = _prompt("Symbol", "AAPL").upper()
    period = _prompt("Period (yfinance format)", "5d")
    interval = _prompt("Interval (yfinance format)", "1m")

    df = get_historical(symbol=symbol, provider=provider, period=period, interval=interval)
    try:
        # pandas formatting
        print(df.tail(10).to_string())
    except Exception:
        print(df)


def _run_one_shot_quote() -> None:
    provider = _choose("Quote mode: choose provider", ["finnhub", "yfinance"], default_idx=1)
    _maybe_prompt_api_key(provider)
    symbol = _prompt("Symbol", "AAPL").upper()
    q = get_quote(symbol=symbol, provider=provider)
    print(asdict(q))


def _run_realtime() -> None:
    provider = _choose("Real-time mode: choose provider", ["finnhub", "yfinance"], default_idx=1)
    _maybe_prompt_api_key(provider)
    symbol = _prompt("Symbol", "AAPL").upper()
    duration = _prompt_int("Duration seconds", 30)
    refresh = _prompt_float("Refresh seconds", 2.0)

    print()
    print("Streaming... (Ctrl+C to stop)")

    def on_update(q: Quote) -> None:
        ts = q.ts_event or int(time.time())
        print(f"[{ts}] {q.symbol} {q.price} ({q.provider})", flush=True)

    try:
        started = time.time()
        stream_realtime(
            provider=provider,
            symbol=symbol,
            duration_seconds=duration,
            refresh_seconds=refresh,
            on_update=on_update,
            finnhub_mode="poll" if provider == "finnhub" else None,
        )
        elapsed = time.time() - started
        print(f"Stream finished after {elapsed:.1f}s.", flush=True)
    except Exception as exc:  # noqa: BLE001
        print(f"ERROR: {type(exc).__name__}: {exc}")
        print("Tip: ensure your API key is set (FINNHUB_API_KEY) or choose yfinance.")


def main(argv: list[str] | None = None) -> None:
    argv = argv or sys.argv[1:]
    if argv and argv[0] in {"-h", "--help"}:
        print("dangdatastream — interactive CLI")
        print("Run: dangdatastream")
        raise SystemExit(0)

    print("dangdatastream")
    print("=============")

    mode = _choose(
        "Choose mode",
        ["real-time stream", "one-shot quote", "historical bars", "exit"],
        default_idx=1,
    )

    if mode == "real-time stream":
        _run_realtime()
        return
    if mode == "one-shot quote":
        _run_one_shot_quote()
        return
    if mode == "historical bars":
        _run_historical()
        return

    print("bye")


if __name__ == "__main__":
    main()

